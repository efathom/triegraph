package raftx

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftdb"
	"triegraph/internal/snapfile"
	"triegraph/internal/testkit"
)

// copyArgs is one OpenSnapshot call.
type copyArgs struct {
	index, term uint64
	cs          *raftpb.ConfState
	at          time.Time
}

// copyRig stands in for a cluster's copy files: a build records the counter
// value its read fixed under the descriptor's id, and an install reads it
// back. Hooks let a test make a build or an install slow.
type copyRig struct {
	mu    sync.Mutex
	files map[string]uint64
	opens []copyArgs
	// write, if set, runs at the start of each Write; abort is closed by
	// Abort. Its error fails the build.
	write func(ctx context.Context, abort <-chan struct{}) error
	// install, if set, runs at the start of each descriptor Install.
	install func(index uint64)
	aborts  atomic.Int64
	// notYet is how many OpenSnapshot calls still refuse with ErrCopyNotYet.
	notYet atomic.Int64
	// refused records when each refusal happened.
	refused []time.Time
}

func newCopyRig() *copyRig { return &copyRig{files: map[string]uint64{}} }

func (r *copyRig) openCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.opens)
}

func (r *copyRig) open(i int) copyArgs {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.opens[i]
}

// openSnapshot is node sm's GroupConfig.OpenSnapshot. It reads the counter
// when called, on the loop goroutine, which is the consistent read.
func (r *copyRig) openSnapshot(sm *counterSM) func(uint64, uint64, *raftpb.ConfState) (SnapshotBuild, error) {
	return func(index, term uint64, cs *raftpb.ConfState) (SnapshotBuild, error) {
		if r.notYet.Add(-1) >= 0 {
			r.mu.Lock()
			r.refused = append(r.refused, time.Now())
			r.mu.Unlock()
			return nil, ErrCopyNotYet
		}
		sm.mu.Lock()
		n := sm.n
		sm.mu.Unlock()
		r.mu.Lock()
		r.opens = append(r.opens, copyArgs{index: index, term: term, cs: proto.Clone(cs).(*raftpb.ConfState), at: time.Now()})
		r.mu.Unlock()
		return &fakeBuild{
			rig: r, n: n, abort: make(chan struct{}),
			desc: snapfile.Descriptor{Partition: 1, Index: index, Term: term, Size: 8},
		}, nil
	}
}

// installer is node sm's GroupConfig.Install: a descriptor is looked up in
// the rig, and anything else is a legacy dump.
func (r *copyRig) installer(sm *counterSM) InstallFunc {
	return func(index uint64, data []byte) error {
		if !snapfile.IsDescriptor(data) {
			return sm.install(index, data)
		}
		d, err := snapfile.ParseDescriptor(data)
		if err != nil {
			return err
		}
		if r.install != nil {
			r.install(index)
		}
		r.mu.Lock()
		n, ok := r.files[d.ID()]
		r.mu.Unlock()
		if !ok {
			return errors.New("no such copy " + d.ID())
		}
		return sm.install(index, binary.BigEndian.AppendUint64(nil, n))
	}
}

type fakeBuild struct {
	rig       *copyRig
	desc      snapfile.Descriptor
	n         uint64
	abort     chan struct{}
	abortOnce sync.Once
}

func (b *fakeBuild) Write(ctx context.Context) ([]byte, error) {
	if b.rig.write != nil {
		if err := b.rig.write(ctx, b.abort); err != nil {
			return nil, err
		}
	}
	b.rig.mu.Lock()
	b.rig.files[b.desc.ID()] = b.n
	b.rig.mu.Unlock()
	return b.desc.Marshal(), nil
}

func (b *fakeBuild) Abort() {
	b.abortOnce.Do(func() {
		b.rig.aborts.Add(1)
		close(b.abort)
	})
}

// gcMem is a MemStorage with a GC like raftdb's with the snapshot bound
// off: truncated to keep entries below applied, never past the pin. It is
// for tests that write too much for a synced store to keep up.
type gcMem struct {
	*memStorage
	pin atomic.Uint64
}

func newGCMem(t *testing.T, keep uint64, every time.Duration) *gcMem {
	m := &gcMem{memStorage: NewMemStorage().(*memStorage)}
	m.pin.Store(NoPin)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tk := time.NewTicker(cmp.Or(every, 2*time.Millisecond))
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
			}
			applied := m.Applied()
			if applied <= keep {
				continue
			}
			target := min(applied-keep, m.pin.Load())
			if first, _ := m.FirstIndex(); target >= first {
				_ = m.Compact(target)
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-done })
	return m
}

func (m *gcMem) PinLog(i uint64) { m.pin.Store(i) }

type copyNode struct {
	g  *Group
	sm *counterSM
	st Storage
}

// copyOpts shapes a copy cluster.
type copyOpts struct {
	durable bool          // raftdb with its GC loop, rather than gcMem
	keep    uint64        // entries the GC keeps below applied
	hold    time.Duration // HoldLaggingFor
	tickMS  int           // 10 if 0
	gcEvery time.Duration // gcMem's interval; 2 ms if 0
}

// startNode starts node id of a copy-building group on net. peers is empty
// for a node joining an existing group.
func (r *copyRig) startNode(t *testing.T, net *memNet, o copyOpts, id uint64, peers []raft.Peer) *copyNode {
	t.Helper()
	var st Storage
	if o.durable {
		db, dst := openGroupStorage(t, t.TempDir())
		stop := make(chan struct{})
		go db.RunGC(stop, raftdb.GCConfig{Interval: 2 * time.Millisecond, KeepEntries: o.keep})
		t.Cleanup(func() { close(stop); _ = db.Close() })
		st = dst
	} else {
		st = newGCMem(t, o.keep, o.gcEvery)
	}
	return r.startNodeOn(t, net, o, id, peers, st)
}

// startNodeOn is startNode on a store the caller made: one that outlives
// the node, to restart it on.
func (r *copyRig) startNodeOn(t *testing.T, net *memNet, o copyOpts, id uint64, peers []raft.Peer, st Storage) *copyNode {
	t.Helper()
	sm := &counterSM{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: id, Peers: peers, TickMS: cmp.Or(o.tickMS, 10), Storage: st,
		Apply: sm.apply, Install: r.installer(sm), OpenSnapshot: r.openSnapshot(sm),
		HoldLaggingFor: o.hold,
		Transport:      &memEnd{net: net, self: id},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	net.set(func() { net.groups[id] = g })
	return &copyNode{g: g, sm: sm, st: st}
}

func newMemNet() *memNet {
	return &memNet{
		groups: map[uint64]*Group{}, isolated: map[uint64]bool{}, holdFrom: map[uint64]bool{},
		dropApp: map[uint64]bool{}, reportSent: true,
	}
}

// copyTrio starts three copy-building voters on net and returns them and
// the leader's id. The transport reports a snapshot sent when it leaves,
// as the rpc transport does on delivery: before the follower installs it.
func (r *copyRig) copyTrio(t *testing.T, net *memNet, o copyOpts) (map[uint64]*copyNode, uint64) {
	t.Helper()
	nodes := map[uint64]*copyNode{}
	for id := uint64(1); id <= 3; id++ {
		nodes[id] = r.startNode(t, net, o, id, threePeers)
	}
	var lead uint64
	waitFor(t, "a leader", func() bool {
		l := nodes[1].g.LeaderID()
		if l != 0 && nodes[l].g.LeaderID() == l {
			lead = l
			return true
		}
		return false
	})
	return nodes, lead
}

func otherThan(nodes map[uint64]*copyNode, lead uint64) uint64 {
	for id := range nodes {
		if id != lead {
			return id
		}
	}
	return 0
}

func firstIndex(st Storage) uint64 {
	first, _ := st.FirstIndex()
	return first
}

// cutOffPastTheLog isolates node id and writes until the leader's log no
// longer holds what id needs next, then reconnects it.
func cutOffPastTheLog(t *testing.T, net *memNet, nodes map[uint64]*copyNode, lead, id uint64) {
	t.Helper()
	net.set(func() { net.isolated[id] = true })
	// Its own log, read each time: messages already on their way when it
	// was cut off still land.
	last := func() uint64 { l, _ := nodes[id].st.LastIndex(); return l }
	deadline := time.Now().Add(testkit.Scale(20 * time.Second))
	for firstIndex(nodes[lead].st) <= last()+1 {
		if time.Now().After(deadline) {
			t.Fatalf("the leader's log still starts at %d with node %d's ending at %d", firstIndex(nodes[lead].st), id, last())
		}
		propose(t, nodes[lead].g, 50)
	}
	net.set(func() { net.isolated[id] = false })
}

// waitCaughtUp waits, bounded, for node id to apply what the leader has,
// then for one more write to reach it: caught up and replicating.
func waitCaughtUp(t *testing.T, nodes map[uint64]*copyNode, lead, id uint64) {
	t.Helper()
	for round := 0; round < 2; round++ {
		deadline := time.Now().Add(testkit.Scale(20 * time.Second))
		for nodes[id].g.AppliedIndex() < nodes[lead].g.AppliedIndex() {
			if time.Now().After(deadline) {
				_ = nodes[lead].g.do(func(rn *raft.RawNode) error {
					t.Logf("leader %d (%v): progress of %d: %+v; first index %d", lead,
						rn.BasicStatus().RaftState, id, rn.Status().Progress[id], firstIndex(nodes[lead].st))
					return nil
				})
				t.Fatalf("node %d stuck at %d, leader at %d", id, nodes[id].g.AppliedIndex(), nodes[lead].g.AppliedIndex())
			}
			time.Sleep(2 * time.Millisecond)
		}
		if round == 0 {
			propose(t, nodes[lead].g, 1)
		}
	}
	// The counts are compared at one index. Compared as read, they raced the
	// entries still applying -- the writer's last batch, cut off when it was
	// stopped, commits over several Readys on a synced store -- and the
	// leader, a message ahead, had counted one more (CI, PR #66).
	deadline := time.Now().Add(testkit.Scale(20 * time.Second))
	for {
		ai, a := counterAt(nodes[id].sm)
		bi, b := counterAt(nodes[lead].sm)
		if ai == bi {
			if a != b {
				t.Fatalf("node %d counts %d entries and the leader %d, both at index %d", id, a, b, ai)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %d's state machine is at %d and the leader's at %d", id, ai, bi)
		}
		time.Sleep(time.Millisecond)
	}
}

// counterAt is sm's last applied index and its count there, read together.
func counterAt(sm *counterSM) (index, n uint64) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.index, sm.n
}

// No follower behind the log means no copy is ever built, however much is
// written: copies are on demand. A follower cut off past the log gets
// exactly one, and is caught up by it.
//
// Exactly one from one leader: a new leader starts with no copy and builds
// its own, so a run in which leadership moved is run again. The hold is
// scaled: a follower that a loaded runner stalls past it is rightly given a
// copy, and that is not the one this counts.
func TestALeaderBuildsACopyOnlyWhenAFollowerNeedsOne(t *testing.T) {
	untilLeadershipHolds(t, func(t *testing.T) bool {
		rig, net := newCopyRig(), newMemNet()
		nodes, lead := rig.copyTrio(t, net, copyOpts{keep: 64, hold: testkit.Scale(time.Second)})
		was := leadershipOf(t, nodes[lead].g)
		propose(t, nodes[lead].g, 20000)
		for id := range nodes {
			waitFor(t, "every follower to apply the writes", func() bool {
				return nodes[id].g.AppliedIndex() >= nodes[lead].g.AppliedIndex()
			})
		}
		if !was.heldOn(nodes[lead].g) {
			return true
		}
		if n := rig.openCount(); n != 0 {
			t.Fatalf("%d copies opened with no follower behind", n)
		}
		if first := firstIndex(nodes[lead].st); first < 10000 {
			t.Fatalf("the leader's log starts at %d after 20000 entries: the GC never ran", first)
		}

		lag := otherThan(nodes, lead)
		cutOffPastTheLog(t, net, nodes, lead, lag)
		waitCaughtUp(t, nodes, lead, lag)
		if !was.heldOn(nodes[lead].g) {
			return true
		}
		if n := rig.openCount(); n != 1 {
			t.Fatalf("%d copies opened for one follower behind the log, want 1", n)
		}
		return false
	})
}

// A copy carries the term of its index and the membership in force at it,
// including a conf change applied before it.
func TestTheCopyCarriesTheTermAndConfStateOfItsIndex(t *testing.T) {
	rig, net := newCopyRig(), newMemNet()
	o := copyOpts{keep: 8, hold: 200 * time.Millisecond}
	nodes, lead := rig.copyTrio(t, net, o)
	leader := nodes[lead].g
	if a := leader.AppliedIndex(); a < 49 {
		propose(t, leader, int(49-a))
	}
	typ, id := raftpb.ConfChangeAddLearnerNode, uint64(4)
	if err := leader.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the learner in the leader's membership", func() bool {
		return slices.Contains(leader.ConfState().GetLearners(), 4)
	})
	if a := leader.AppliedIndex(); a < 60 {
		propose(t, leader, int(60-a))
	}
	waitFor(t, "the leader's log to be truncated", func() bool { return firstIndex(nodes[lead].st) > 30 })

	nodes[4] = rig.startNode(t, net, o, 4, nil)
	waitCaughtUp(t, nodes, lead, 4)
	snap, err := nodes[4].st.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	md := snap.GetMetadata()
	// The copy the learner installed: not always the first opened. A leader
	// change, or the log moving past a first copy before it was sent,
	// opens another, and comparing the learner's with the first then
	// compares two copies.
	var (
		got   copyArgs
		found bool
	)
	for i := range rig.openCount() {
		if o := rig.open(i); o.index == md.GetIndex() {
			got, found = o, true
		}
	}
	if !found {
		t.Fatalf("the learner installed a snapshot at %d, and no copy was opened there (%d opened)",
			md.GetIndex(), rig.openCount())
	}
	if got.index < 60 {
		t.Errorf("the copy is at %d, want the leader's applied index, at least 60", got.index)
	}
	term, err := nodes[lead].st.Term(got.index)
	if err != nil {
		term = 0 // compacted since; compare with the snapshot the learner holds
	}
	if md.GetIndex() != got.index || md.GetTerm() != got.term || (term != 0 && term != got.term) {
		t.Errorf("the copy was opened at (%d, %d), the leader's log has term %d there, and the learner "+
			"installed a snapshot at (%d, %d)", got.index, got.term, term, md.GetIndex(), md.GetTerm())
	}
	for what, cs := range map[string]*raftpb.ConfState{"opened": got.cs, "sent": md.GetConfState()} {
		if !slices.Equal(sorted(cs.GetVoters()), []uint64{1, 2, 3}) || !slices.Equal(cs.GetLearners(), []uint64{4}) {
			t.Errorf("the copy %s carries membership %v, want voters 1-3 and learner 4", what, cs)
		}
	}
}

func sorted(s []uint64) []uint64 {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}

// writer proposes to g as fast as it applies until stopped. Stopping it
// again returns what the first stop did. A stop waits for the writer at
// most writerStopWait, and is an error if it has not stopped by then.
//
// The stop is checked every round, not only by WaitApplied: WaitApplied
// returns at once, without looking at its context, when the index is
// applied already -- which is every round on a group that keeps up -- so
// a writer that relied on it never stopped (found under -race).
func writer(g *Group) (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		for {
			if ctx.Err() != nil {
				errc <- nil
				return
			}
			want := g.AppliedIndex() + 16
			for i := 0; i < 16; i++ {
				if err := g.Propose([]byte{byte(i)}); err != nil {
					errc <- err
					return
				}
			}
			if err := g.WaitApplied(ctx, want); err != nil {
				errc <- nil
				return
			}
		}
	}()
	// Once: a test may stop it, and stop it again on its way out.
	return sync.OnceValue(func() error {
		cancel()
		select {
		case err := <-errc:
			return err
		case <-time.After(testkit.Scale(writerStopWait)):
			return fmt.Errorf("the writer did not stop within %v", testkit.Scale(writerStopWait))
		}
	})
}

// writerStopWait bounds a writer's stop: one round of proposals.
const writerStopWait = 20 * time.Second

// A copy being built, and then being installed, pins the leader's log at
// its index, so the follower can be caught up from the log once it has
// installed it. Without the pin the log moves past the copy under the
// write load, and the follower would need another copy, forever. The
// install outlasts what the kept tail would survive, and the transport
// reports the copy sent before it begins: the pin does not depend on raft
// still waiting on the snapshot.
func TestABuildingCopyPinsTheLog(t *testing.T) {
	rig, net := newCopyRig(), newMemNet()
	// A leader change would lose the pins, which a new leader does not
	// have. With one follower installing, the leader's quorum rests on the
	// other alone: the longer tick keeps it under this write load on a
	// synced store, with the race detector on.
	o := copyOpts{durable: true, keep: 16, hold: time.Second, tickMS: 50}
	nodes, lead := rig.copyTrio(t, net, o)
	leader := nodes[lead].g
	propose(t, leader, 50)
	lag := otherThan(nodes, lead)
	rig.write = func(ctx context.Context, abort <-chan struct{}) error {
		select {
		case <-time.After(3 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-abort:
			return errors.New("aborted")
		}
	}
	var installEnd atomic.Uint64 // the leader's applied index when the install ended
	rig.install = func(index uint64) {
		// Long enough for the log to have moved well past the copy, and
		// for the hold on a follower that answers nothing meanwhile to
		// have lapsed: only the copy's own pin is left.
		begun := time.Now()
		deadline := begun.Add(20 * time.Second)
		for (leader.AppliedIndex() < index+20*o.keep || time.Since(begun) < 2*o.hold) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		installEnd.Store(leader.AppliedIndex())
	}
	cutOffPastTheLog(t, net, nodes, lead, lag)

	stopWriting := writer(leader)
	var passed atomic.Uint64 // a first index seen past the pinned copy
	watchDone, watched := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-watchDone:
				return
			case <-time.After(200 * time.Microsecond):
			}
			if rig.openCount() == 0 {
				continue
			}
			n := rig.open(0).index
			// First index, then the follower: if it has not installed the
			// copy after the leader's log has moved past it, the log moved
			// while the copy was still in flight.
			first := firstIndex(nodes[lead].st)
			if first > n+1 && nodes[lag].g.AppliedIndex() < n {
				passed.Store(first)
			}
		}
	}()
	deadline := time.Now().Add(30 * time.Second)
	for installEnd.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if err := stopWriting(); err != nil {
		t.Fatal(err)
	}
	waitCaughtUp(t, nodes, lead, lag)
	close(watchDone)
	<-watched

	if rig.openCount() != 1 {
		t.Fatalf("%d copies were built, want 1", rig.openCount())
	}
	n := rig.open(0).index
	if p := passed.Load(); p != 0 {
		t.Fatalf("the leader's log started at %d, past the copy at %d, before the follower installed it", p, n)
	}
	if end := installEnd.Load(); end < n+20*o.keep {
		t.Fatalf("the leader was at %d when the install of %d ended: the write load did not outrun the kept tail", end, n)
	}
	waitFor(t, "the log to be truncated past the installed copy", func() bool {
		propose(t, leader, 1)
		return firstIndex(nodes[lead].st) > n+1
	})
}

// A copy that never finishes holds the log for CopyPinFor and no longer.
//
// The pin is the leader's, and one that steps down drops it: the tick is
// long enough that the write load does not cost the leader its quorum, and
// a run in which leadership moved anyway is run again.
func TestTheCopyPinLiftsAfterCopyPinFor(t *testing.T) {
	old := CopyPinFor
	CopyPinFor = 200 * time.Millisecond
	t.Cleanup(func() { CopyPinFor = old })
	untilLeadershipHolds(t, func(t *testing.T) bool {
		rig, net := newCopyRig(), newMemNet()
		rig.write = func(_ context.Context, abort <-chan struct{}) error {
			<-abort // past its deadline too: it never finishes
			return errors.New("aborted")
		}
		nodes, lead := rig.copyTrio(t, net, copyOpts{keep: 16, hold: 100 * time.Millisecond, tickMS: 50})
		leader := nodes[lead].g
		was := leadershipOf(t, leader)
		propose(t, leader, 50)
		lag := otherThan(nodes, lead)
		cutOffPastTheLog(t, net, nodes, lead, lag)
		waitFor(t, "a copy to be opened", func() bool { return rig.openCount() > 0 })
		stopWriting := writer(leader)
		defer func() { _ = stopWriting() }()
		opened := rig.open(0)
		deadline := time.Now().Add(testkit.Scale(20 * time.Second))
		for firstIndex(nodes[lead].st) <= opened.index+1 {
			if time.Now().After(deadline) {
				t.Fatalf("the log still starts at %d, pinned by the copy at %d", firstIndex(nodes[lead].st), opened.index)
			}
			time.Sleep(time.Millisecond)
		}
		held := time.Since(opened.at)
		if !was.heldOn(leader) {
			return true
		}
		if held < CopyPinFor {
			t.Fatalf("the log moved past the copy after %v, before CopyPinFor (%v)", held, CopyPinFor)
		}
		if err := stopWriting(); err != nil {
			t.Fatal(err)
		}
		leader.Stop()
		if rig.aborts.Load() != 1 {
			t.Fatalf("%d builds were aborted when the leader stopped, want 1", rig.aborts.Load())
		}
		return false
	})
}

// storedGroup is a raftdb store for group 1 holding a snapshot at index 10
// with data, a hard state committing it, and nothing applied.
func storedGroup(t *testing.T, data []byte) Storage {
	t.Helper()
	db, st := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	snap := &raftpb.Snapshot{
		Data: data,
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(10), Term: proto.Uint64(5),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	hs := &raftpb.HardState{Term: proto.Uint64(5), Commit: proto.Uint64(10)}
	if err := st.Save(snap, hs, nil); err != nil {
		t.Fatal(err)
	}
	return st
}

// installs records the calls to an install function.
type installs struct {
	mu    sync.Mutex
	calls []string
}

func (r *installs) fn(kind string) InstallFunc {
	return func(index uint64, data []byte) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.calls = append(r.calls, kind+":"+string(binary.BigEndian.AppendUint64(nil, index))+string(data))
		return nil
	}
}

func (r *installs) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func call(kind string, index uint64, data []byte) string {
	return kind + ":" + string(binary.BigEndian.AppendUint64(nil, index)) + string(data)
}

func startStored(t *testing.T, st Storage, applied uint64, rec *installs) *Group {
	t.Helper()
	sm := &counterSM{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Storage: st, Applied: applied, TickMS: 1,
		Apply: sm.apply, Install: rec.fn("install"), InstallLegacy: rec.fn("legacy"),
		OpenSnapshot: newCopyRig().openSnapshot(sm),
		Transport:    &recordingTransport{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	return g
}

// A state machine behind a stored copy's descriptor is caught up by
// installing that copy, through Install.
func TestADescriptorCatchUpCallsInstall(t *testing.T) {
	desc := snapfile.Descriptor{Partition: 1, Index: 10, Term: 5, Size: 8}.Marshal()
	st := storedGroup(t, desc)
	rec := &installs{}
	g := startStored(t, st, 0, rec)
	if err := g.Err(); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.list(), []string{call("install", 10, desc)}; !slices.Equal(got, want) {
		t.Fatalf("installs %q, want %q", got, want)
	}
	if g.AppliedIndex() != 10 {
		t.Fatalf("applied %d after the install, want 10", g.AppliedIndex())
	}
}

// An old-format record, a whole dump, is installed with InstallLegacy and
// then rewritten as metadata only, so it is never installed again.
func TestALegacyRecordIsInstalledOnceAndRewritten(t *testing.T) {
	dump := binary.BigEndian.AppendUint64(nil, 7)
	st := storedGroup(t, dump)
	rec := &installs{}
	g := startStored(t, st, 0, rec)
	if err := g.Err(); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.list(), []string{call("legacy", 10, dump)}; !slices.Equal(got, want) {
		t.Fatalf("installs %q, want %q", got, want)
	}
	snap, err := st.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.GetData()) != 0 || snap.GetMetadata().GetIndex() != 10 {
		t.Fatalf("the record holds %d bytes at %d after the install, want none at 10",
			len(snap.GetData()), snap.GetMetadata().GetIndex())
	}
	g.Stop()
	g = startStored(t, st, 10, rec)
	if err := g.Err(); err != nil {
		t.Fatal(err)
	}
	if got := rec.list(); len(got) != 1 {
		t.Fatalf("installs %q after a restart, want the one before it", got)
	}
}

// A state machine that keeps its own applied index, and has none, has
// applied nothing, whatever the Raft store recorded. That is a data store
// emptied, or never written, under a log from the last release: its
// whole-dump record is what catches it up, and taking the Raft store's
// applied index instead would leave the partition with no rows at all.
func TestAnEmptyStateMachineThatKnowsItsAppliedIndexInstallsTheLegacyRecord(t *testing.T) {
	dump := binary.BigEndian.AppendUint64(nil, 7)
	st := storedGroup(t, dump)
	if err := st.SetApplied(10); err != nil {
		t.Fatal(err)
	}
	rec := &installs{}
	sm := &counterSM{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Storage: st, Applied: 0, AppliedKnown: true, TickMS: 1,
		Apply: sm.apply, Install: rec.fn("install"), InstallLegacy: rec.fn("legacy"),
		OpenSnapshot: newCopyRig().openSnapshot(sm),
		Transport:    &recordingTransport{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	if err := g.Err(); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.list(), []string{call("legacy", 10, dump)}; !slices.Equal(got, want) {
		t.Fatalf("installs %q, want %q", got, want)
	}
}

// A state machine behind the log with no copy to catch it up does not
// start, and nothing is discarded to make it: not the log, not the hard
// state.
func TestDataBehindTheLogWithNoCopyStopsTheGroup(t *testing.T) {
	for name, st := range map[string]func(t *testing.T) Storage{
		"an emptied record": func(t *testing.T) Storage { return storedGroup(t, nil) },
		"no record": func(t *testing.T) Storage {
			db, st := openGroupStorage(t, t.TempDir())
			t.Cleanup(func() { _ = db.Close() })
			var es []*raftpb.Entry
			for i := uint64(1); i <= 20; i++ {
				es = append(es, &raftpb.Entry{Term: proto.Uint64(5), Index: proto.Uint64(i)})
			}
			hs := &raftpb.HardState{Term: proto.Uint64(5), Commit: proto.Uint64(20)}
			if err := st.Save(nil, hs, es); err != nil {
				t.Fatal(err)
			}
			if err := st.Compact(10); err != nil {
				t.Fatal(err)
			}
			return st
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := st(t)
			hs0, _, _ := st.InitialState()
			first0, last0 := firstIndex(st), func() uint64 { l, _ := st.LastIndex(); return l }()
			rec := &installs{}
			g := startStored(t, st, 0, rec)
			err := g.Err()
			if err == nil || !strings.Contains(err.Error(), "gap") {
				t.Fatalf("the group started with error %v, want one naming the gap", err)
			}
			if perr := g.Propose([]byte("x")); perr == nil || !strings.Contains(perr.Error(), "gap") {
				t.Fatalf("Propose on the stopped group = %v, want the gap", perr)
			}
			if got := rec.list(); len(got) != 0 {
				t.Fatalf("installs %q with nothing to install", got)
			}
			hs, _, _ := st.InitialState()
			last, _ := st.LastIndex()
			if !proto.Equal(hs, hs0) || firstIndex(st) != first0 || last != last0 {
				t.Fatalf("the store changed: hard state %v -> %v, log [%d,%d] -> [%d,%d]",
					hs0, hs, first0, last0, firstIndex(st), last)
			}
		})
	}
}

// A follower every copy to which fails -- its disk is full, its receive
// stalls -- holds the log at the copy's index for CopyPinFor from when it
// first needed the copy, and no longer: each retry does not start the
// time again. The GC runs seldom, as in production, so that it does not
// slip through the moment between a failure and the next send.
func TestAFollowerThatAlwaysFailsDoesNotPinTheLogForever(t *testing.T) {
	old := CopyPinFor
	CopyPinFor = 300 * time.Millisecond
	t.Cleanup(func() { CopyPinFor = old })
	// The pin is the leader's: see TestTheCopyPinLiftsAfterCopyPinFor.
	untilLeadershipHolds(t, func(t *testing.T) bool {
		rig, net := newCopyRig(), newMemNet()
		net.dropSnaps = map[uint64]int{}
		nodes, lead := rig.copyTrio(t, net, copyOpts{keep: 16, hold: 100 * time.Millisecond, gcEvery: 50 * time.Millisecond, tickMS: 50})
		leader := nodes[lead].g
		was := leadershipOf(t, leader)
		propose(t, leader, 50)
		lag := otherThan(nodes, lead)
		net.set(func() { net.dropSnaps[lag] = 1 << 30 })
		cutOffPastTheLog(t, net, nodes, lead, lag)
		stopWriting := writer(leader)
		defer func() { _ = stopWriting() }()
		waitFor(t, "a copy to be sent and to fail", func() bool { return net.dropped.Load() > 0 })
		n := rig.open(0).index
		deadline := time.Now().Add(testkit.Scale(20 * time.Second))
		for firstIndex(nodes[lead].st) <= n+1 {
			if time.Now().After(deadline) {
				t.Fatalf("the log still starts at %d, held at the copy at %d by a follower that fails every send (%d sends failed)",
					firstIndex(nodes[lead].st), n, net.dropped.Load())
			}
			time.Sleep(time.Millisecond)
		}
		held := time.Since(rig.open(0).at)
		if !was.heldOn(leader) {
			return true
		}
		if held < CopyPinFor {
			t.Fatalf("the log moved past the copy after %v, before CopyPinFor (%v)", held, CopyPinFor)
		}
		return false
	})
}

// A follower that fails every copy does not cost a build every
// CopyPinFor: once its copy's time is up without an install, no build is
// started for it for CopyPinFor, then twice that, and so on. Each copy it
// is sent after a backoff still pins the log for CopyPinFor.
func TestAnAlwaysFailingFollowerBacksOffItsBuilds(t *testing.T) {
	old := CopyPinFor
	// Scaled: the builds are counted over a window of CopyPinFor, and a
	// runner that stalls for a good part of one shifts them out of it.
	CopyPinFor = testkit.Scale(300 * time.Millisecond)
	t.Cleanup(func() { CopyPinFor = old })
	// The pins and the backoff are the leader's, and a new leader builds at
	// once: see TestTheCopyPinLiftsAfterCopyPinFor.
	untilLeadershipHolds(t, func(t *testing.T) bool {
		rig, net := newCopyRig(), newMemNet()
		net.dropSnaps = map[uint64]int{}
		nodes, lead := rig.copyTrio(t, net, copyOpts{keep: 16, hold: 100 * time.Millisecond, gcEvery: 20 * time.Millisecond, tickMS: 50})
		leader := nodes[lead].g
		was := leadershipOf(t, leader)
		propose(t, leader, 50)
		lag := otherThan(nodes, lead)
		net.set(func() { net.dropSnaps[lag] = 1 << 30 })
		cutOffPastTheLog(t, net, nodes, lead, lag)
		stopWriting := writer(leader)
		defer func() { _ = stopWriting() }()
		waitFor(t, "a copy to be opened", func() bool { return rig.openCount() > 0 })
		start := rig.open(0).at
		end := start.Add(6 * CopyPinFor)
		for time.Now().Before(end) {
			// Each copy pins while its time runs: sampled well inside it, the
			// log has not moved past it.
			first := firstIndex(nodes[lead].st)
			now := time.Now()
			for i := range rig.openCount() {
				o := rig.open(i)
				if now.Sub(o.at) < CopyPinFor*7/10 && first > o.index+1 {
					if !was.heldOn(leader) {
						return true
					}
					t.Fatalf("the log starts at %d, past copy %d at %d, %v after it was opened",
						first, i, o.index, now.Sub(o.at))
				}
			}
			time.Sleep(time.Millisecond)
		}
		if !was.heldOn(leader) {
			return true
		}
		builds := 0
		for i := range rig.openCount() {
			if rig.open(i).at.Before(end) {
				builds++
			}
		}
		if builds > 3 {
			t.Fatalf("%d copies built over 6×CopyPinFor for a follower that fails every one, want at most 3", builds)
		}
		if builds < 2 {
			t.Fatalf("%d copies built over 6×CopyPinFor: the follower was never tried again", builds)
		}
		return false
	})
}

// A follower that fails its copies until one expires, and then recovers,
// is caught up once its backoff is over: within a few CopyPinFor.
func TestAFollowerThatRecoversAfterBackoffCatchesUp(t *testing.T) {
	old := CopyPinFor
	CopyPinFor = 300 * time.Millisecond
	t.Cleanup(func() { CopyPinFor = old })
	rig, net := newCopyRig(), newMemNet()
	net.dropSnaps = map[uint64]int{}
	nodes, lead := rig.copyTrio(t, net, copyOpts{keep: 16, hold: 100 * time.Millisecond, gcEvery: 20 * time.Millisecond})
	leader := nodes[lead].g
	propose(t, leader, 50)
	lag := otherThan(nodes, lead)
	net.set(func() { net.dropSnaps[lag] = 1 << 30 })
	cutOffPastTheLog(t, net, nodes, lead, lag)
	stopWriting := writer(leader)
	waitFor(t, "a copy to be sent and to fail", func() bool { return net.dropped.Load() > 0 })
	// Past the copy's time, uninstalled: the follower is backed off.
	expired := rig.open(0).at.Add(CopyPinFor + 50*time.Millisecond)
	waitFor(t, "the copy's time to run out", func() bool { return time.Now().After(expired) })
	net.set(func() { net.dropSnaps[lag] = 0 })
	waitFor(t, "the recovered follower to install a copy", func() bool { return nodes[lag].g.Installs() > 0 })
	installed := time.Now()
	// Judged when the leader decided to build again, not when the copy
	// landed: the build, send and install that follow take what a loaded
	// runner gives them (CI: installed 1.1s after the follower recovered).
	// The backoff began when the first copy's time ran out and lasts one
	// CopyPinFor; the build after it waits only for the next probe. The
	// bug is a backoff far longer than that, up to copyRetryMax.
	backoffEnd := rig.open(0).at.Add(2 * CopyPinFor)
	if rig.openCount() < 2 {
		// The log still reached back to the first copy, and it was sent
		// again once the backoff ended: no build to judge, so the install.
		if limit := backoffEnd.Add(testkit.Scale(3 * CopyPinFor)); installed.After(limit) {
			t.Fatalf("the first copy, sent again, was installed %v after the backoff ended, want within %v",
				installed.Sub(backoffEnd), limit.Sub(backoffEnd))
		}
	} else if next, limit := rig.open(1).at, backoffEnd.Add(testkit.Scale(CopyPinFor)); next.After(limit) {
		t.Fatalf("the copy after the backoff was opened %v after the backoff ended, want within %v",
			next.Sub(backoffEnd), limit.Sub(backoffEnd))
	}
	if err := stopWriting(); err != nil {
		t.Fatal(err)
	}
	waitCaughtUp(t, nodes, lead, lag)
}

// A ready copy nobody has been sent for a while is forgotten before the
// copy directory can sweep its file, so raft is never offered a copy whose
// file is gone: on an idle partition the log would otherwise reach back to
// it for ever, and every send of it would fail. One used recently is
// offered as before.
func TestAnUnusedReadyCopyIsForgottenBeforeItsFileIsSwept(t *testing.T) {
	g := startStored(t, NewMemStorage(), 0, &installs{})
	// Built under the group's configuration: loop goroutine only.
	ready := func(used time.Time) *readyCopy {
		return &readyCopy{used: used, sent: true, snap: &raftpb.Snapshot{
			Data: snapfile.Descriptor{Partition: 1, Index: 1, Term: 1}.Marshal(),
			Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: cloneConfState(g.copies.cs),
			},
		}}
	}
	check := func(used time.Time, offered bool) {
		t.Helper()
		if err := g.do(func(*raft.RawNode) error {
			g.copies.ready = ready(used)
			snap, err := g.copySnapshot()
			if got := err == nil && snap != nil; got != offered {
				t.Errorf("a copy last used %v ago: offered %v (%v), want %v",
					time.Since(used).Round(time.Second), got, err, offered)
			}
			if !offered && g.copies.ready != nil {
				t.Error("the stale ready copy was kept")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check(time.Now(), true)
	check(time.Now().Add(-snapfile.UnusedAfter), false)

	// A transfer that held the file open until it ended restarts the clock
	// when it is reported, failed or not: a long send that fails is resent
	// from the same copy.
	if err := g.do(func(*raft.RawNode) error {
		g.copies.ready = ready(time.Now().Add(-snapfile.UnusedAfter))
		g.copies.attempts[2] = copyAttempt{index: 1, began: time.Now().Add(-snapfile.UnusedAfter)}
		g.copyReported(2)
		if snap, err := g.copySnapshot(); err != nil || snap == nil {
			t.Errorf("a copy whose long transfer just ended was not offered: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A state machine not ready to be copied yet (ErrCopyNotYet) is asked again
// shortly, and the refusals are not failures: they do not back the builds
// off, so the copy is built as soon as it is ready rather than up to a
// minute later.
func TestACopyNotReadyYetIsAskedForAgainWithoutBackingOff(t *testing.T) {
	rig, net := newCopyRig(), newMemNet()
	const refusals = 5
	rig.notYet.Store(refusals)
	nodes, lead := rig.copyTrio(t, net, copyOpts{keep: 64, hold: time.Second})
	lag := otherThan(nodes, lead)
	cutOffPastTheLog(t, net, nodes, lead, lag)
	waitCaughtUp(t, nodes, lead, lag)
	rig.mu.Lock()
	refused := slices.Clone(rig.refused)
	rig.mu.Unlock()
	if len(refused) != refusals {
		t.Fatalf("%d refusals seen, want %d", len(refused), refusals)
	}
	if n := rig.openCount(); n != 1 {
		t.Fatalf("%d copies opened after the refusals, want 1", n)
	}
	// Backed off as failures, the fifth refusal would come 1+2+4+8 seconds
	// after the first.
	if took := rig.open(0).at.Sub(refused[0]); took > 3*copyRetryMin {
		t.Fatalf("the copy was opened %v after the first refusal: the refusals backed the builds off", took)
	}
}

// A peer whose next entry is the log's first, index 1, is sent a copy and
// never the log from its start: a placeholder replica is filled only by a
// copy, whoever leads. The log still begins at 1 when the copy is asked
// for: the GC keeps more than is written by then. While the learner waits
// for its copy it holds nothing: more writes, and the leader's log is
// truncated.
func TestAPeerAtTheLogsStartIsSentACopy(t *testing.T) {
	untilLeadershipHolds(t, func(t *testing.T) bool {
		rig, net := newCopyRig(), newMemNet()
		var fromStart atomic.Int64
		net.sent = func(m *raftpb.Message) {
			if m.GetType() != raftpb.MsgApp || m.GetTo() != 4 {
				return
			}
			for _, e := range m.GetEntries() {
				if e.GetIndex() == 1 {
					fromStart.Add(1)
				}
			}
		}
		var installed atomic.Int64
		rig.install = func(uint64) { installed.Add(1) }
		// The build waits for release, so the learner waits for its copy
		// while the leader writes.
		release, building := make(chan struct{}), make(chan struct{}, 1)
		rig.write = func(ctx context.Context, abort <-chan struct{}) error {
			select {
			case building <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return nil
			case <-abort:
				return errors.New("aborted")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		var once sync.Once
		releaseBuild := func() { once.Do(func() { close(release) }) }
		t.Cleanup(releaseBuild)

		o := copyOpts{keep: 64, hold: time.Minute}
		nodes, lead := rig.copyTrio(t, net, o)
		leader := nodes[lead].g
		was := leadershipOf(t, leader)
		nodes[4] = rig.startNode(t, net, o, 4, nil)
		typ, id := raftpb.ConfChangeAddLearnerNode, uint64(4)
		if err := leader.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the learner in the leader's membership", func() bool {
			return slices.Contains(leader.ConfState().GetLearners(), 4)
		})
		propose(t, leader, 50)
		testkit.WaitFor(t, 20*time.Second, func() bool {
			select {
			case <-building:
				return true
			default:
				return fromStart.Load() > 0
			}
		}, "a copy to be built for the learner")
		if n := fromStart.Load(); n > 0 {
			t.Fatalf("%d appends carrying index 1 sent to the learner", n)
		}
		if first := firstIndex(nodes[lead].st); first != 1 {
			t.Fatalf("the leader's log starts at %d, want 1: the test needs a log not yet truncated", first)
		}
		propose(t, leader, 50)
		waitFor(t, "the leader's log to be truncated while the learner waits for its copy", func() bool {
			return firstIndex(nodes[lead].st) > 1
		})
		releaseBuild()
		waitCaughtUp(t, nodes, lead, 4)
		// The copy carries the membership: the learner knows it is one
		// without having applied the conf change that made it so.
		if cs := nodes[4].g.ConfState(); !slices.Equal(cs.GetLearners(), []uint64{4}) ||
			!slices.Equal(sorted(cs.GetVoters()), []uint64{1, 2, 3}) {
			t.Fatalf("the learner's membership after its copy is %v, want voters 1-3 and learner 4", cs)
		}
		if !was.heldOn(leader) {
			return true
		}
		if n := installed.Load(); n != 1 {
			t.Fatalf("the learner installed %d copies, want 1", n)
		}
		if n := fromStart.Load(); n > 0 {
			t.Fatalf("%d appends carrying index 1 sent to the learner", n)
		}
		return false
	})
}

// A group restarted before it applied anything applies its log from index
// 1: the floor raft sees is only for a group that has applied something.
func TestARestartBeforeTheFirstApplyStillApplies(t *testing.T) {
	st := NewMemStorage()
	start := func(sm *counterSM) *Group {
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: 1, Peers: []raft.Peer{{ID: 1}}, Storage: st, Volatile: true, TickMS: 1,
			Apply: sm.apply, Install: newCopyRig().installer(sm), OpenSnapshot: newCopyRig().openSnapshot(sm),
			Transport: &recordingTransport{},
		})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := start(&counterSM{})
	waitFor(t, "a leader", func() bool { return g.LeaderID() == 1 })
	propose(t, g, 20)
	want := g.AppliedIndex()
	g.Stop()

	sm := &counterSM{}
	g = start(sm)
	t.Cleanup(g.Stop)
	waitFor(t, "the restarted group to apply its log", func() bool { return g.AppliedIndex() >= want })
	if first := firstIndex(st); first != 1 {
		t.Fatalf("the log starts at %d, want 1: the test needs a log that is not truncated", first)
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.n != 20 {
		t.Fatalf("the restarted group applied %d commands, want the 20 written", sm.n)
	}
}

// A group that cannot build a copy on demand keeps catching a peer at
// Next 1 up from the log: it has no copy to send instead, and floored it
// would strand the peer for good.
func TestWithoutCopiesAPeerAtTheLogsStartIsCaughtUpFromTheLog(t *testing.T) {
	net := newMemNet()
	start := func(id uint64, peers []raft.Peer) (*Group, *counterSM) {
		sm := &counterSM{}
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: id, Peers: peers, TickMS: 1,
			Apply: sm.apply, Transport: &memEnd{net: net, self: id},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(g.Stop)
		net.set(func() { net.groups[id] = g })
		return g, sm
	}
	leader, lsm := start(1, []raft.Peer{{ID: 1}})
	waitFor(t, "a leader", func() bool { return leader.LeaderID() == 1 })
	propose(t, leader, 20)
	learner, sm := start(2, nil)
	typ, id := raftpb.ConfChangeAddLearnerNode, uint64(2)
	if err := leader.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		t.Fatal(err)
	}
	propose(t, leader, 1)
	waitFor(t, "the learner to apply the log", func() bool {
		return learner.AppliedIndex() >= leader.AppliedIndex()
	})
	waitFor(t, "the learner's state machine at the leader's index", func() bool {
		i, _ := counterAt(sm)
		li, _ := counterAt(lsm)
		return i == li
	})
	i, n := counterAt(sm)
	li, ln := counterAt(lsm)
	if i != li || n != ln {
		t.Fatalf("the learner counts %d commands at %d and the leader %d at %d", n, i, ln, li)
	}
}

// The floor is every replica's, so a new leader also sends a peer at Next
// 1 a copy and never the log from its start: leadership moves while the
// learner waits for its copy, and it is still filled by exactly one copy.
func TestAPeerAtTheLogsStartIsSentACopyAfterALeaderChange(t *testing.T) {
	rig, net := newCopyRig(), newMemNet()
	var fromStart atomic.Int64
	net.sent = func(m *raftpb.Message) {
		if m.GetType() != raftpb.MsgApp || m.GetTo() != 4 {
			return
		}
		for _, e := range m.GetEntries() {
			if e.GetIndex() == 1 {
				fromStart.Add(1)
			}
		}
	}
	var installed atomic.Int64
	rig.install = func(uint64) { installed.Add(1) }
	// Every build waits for release: the first leader's, and the new
	// leader's own.
	release := make(chan struct{})
	var builds atomic.Int64
	rig.write = func(ctx context.Context, abort <-chan struct{}) error {
		builds.Add(1)
		select {
		case <-release:
			return nil
		case <-abort:
			return errors.New("aborted")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var once sync.Once
	releaseBuilds := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseBuilds)

	o := copyOpts{keep: 64, hold: time.Minute}
	nodes, lead := rig.copyTrio(t, net, o)
	leader := nodes[lead].g
	nodes[4] = rig.startNode(t, net, o, 4, nil)
	typ, id := raftpb.ConfChangeAddLearnerNode, uint64(4)
	if err := leader.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the learner in the leader's membership", func() bool {
		return slices.Contains(leader.ConfState().GetLearners(), 4)
	})
	propose(t, leader, 20)
	waitFor(t, "a copy to be built for the learner", func() bool {
		return builds.Load() >= 1 || fromStart.Load() > 0
	})
	if n := fromStart.Load(); n > 0 {
		t.Fatalf("%d appends carrying index 1 sent to the learner", n)
	}

	next := otherThan(map[uint64]*copyNode{1: nodes[1], 2: nodes[2], 3: nodes[3]}, lead)
	if err := leader.TransferLeader(next); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leadership to move", func() bool {
		l := nodes[next].g.LeaderID()
		return l != 0 && l != lead && nodes[l].g.LeaderID() == l
	})
	newLead := nodes[next].g.LeaderID()
	propose(t, nodes[newLead].g, 20)
	waitFor(t, "the new leader to build its own copy for the learner", func() bool {
		return builds.Load() >= 2 || fromStart.Load() > 0
	})
	if n := fromStart.Load(); n > 0 {
		t.Fatalf("%d appends carrying index 1 sent to the learner after the leader change", n)
	}
	releaseBuilds()
	waitFor(t, "the learner to apply what the new leader has", func() bool {
		l := nodes[4].g.LeaderID()
		return l != 0 && nodes[4].g.AppliedIndex() >= nodes[l].g.AppliedIndex()
	})
	if n := installed.Load(); n != 1 {
		t.Fatalf("the learner installed %d copies, want 1", n)
	}
	if n := fromStart.Load(); n > 0 {
		t.Fatalf("%d appends carrying index 1 sent to the learner", n)
	}
}

// A replica filled by a copy reports the ConfVer of the leader at the
// copy's index -- the copy carries it -- and keeps it across a restart and
// in step through the next conf change. PD's epoch check compares it with
// the operator's: a low one on a copy-seeded leader would refuse them all.
func TestACopySeededReplicaHasTheLeadersConfVer(t *testing.T) {
	rig, net := newCopyRig(), newMemNet()
	o := copyOpts{keep: 64, hold: time.Minute}
	nodes, lead := rig.copyTrio(t, net, o)
	leader := nodes[lead].g
	db, st := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	nodes[4] = rig.startNodeOn(t, net, o, 4, nil, st)
	addLearner := func(id uint64) {
		t.Helper()
		typ := raftpb.ConfChangeAddLearnerNode
		if err := nodes[lead].g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the learner in membership", func() bool {
			return slices.Contains(nodes[4].g.ConfState().GetLearners(), id)
		})
	}
	sameConfVer := func(when string) {
		t.Helper()
		waitFor(t, "the learner to apply what the leader has", func() bool {
			return nodes[4].g.AppliedIndex() >= leader.AppliedIndex()
		})
		if got, want := nodes[4].g.ConfVer(), leader.ConfVer(); got != want {
			t.Fatalf("%s: the learner's ConfVer is %d and the leader's %d", when, got, want)
		}
	}
	addLearner(4)
	propose(t, leader, 10)
	sameConfVer("after its copy")
	if n := nodes[4].g.Installs(); n != 1 {
		t.Fatalf("the learner installed %d snapshots, want 1: it must be seeded by a copy", n)
	}

	nodes[4].g.Stop()
	nodes[4] = rig.startNodeOn(t, net, o, 4, nil, st)
	propose(t, leader, 1)
	sameConfVer("after a restart")

	addLearner(5)
	propose(t, leader, 1)
	sameConfVer("after one more conf change")
}

// A restart that replays conf changes it already counted does not count
// them again: the ConfVer is the same before and after.
func TestARestartDoesNotCountReplayedConfChangesAgain(t *testing.T) {
	db, st := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	start := func() *Group {
		sm := &counterSM{}
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: 1, Peers: []raft.Peer{{ID: 1}}, Storage: st, Volatile: true, TickMS: 1,
			Apply: sm.apply, Install: newCopyRig().installer(sm), OpenSnapshot: newCopyRig().openSnapshot(sm),
			Transport: &recordingTransport{},
		})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := start()
	waitFor(t, "a leader", func() bool { return g.LeaderID() == 1 })
	typ, id := raftpb.ConfChangeAddLearnerNode, uint64(2)
	if err := g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the learner in membership", func() bool { return slices.Contains(g.ConfState().GetLearners(), 2) })
	propose(t, g, 1)
	want := g.ConfVer()
	g.Stop()

	// Volatile with nothing applied: the whole log is replayed.
	g = start()
	t.Cleanup(g.Stop)
	waitFor(t, "the log replayed", func() bool { return slices.Contains(g.ConfState().GetLearners(), 2) && g.AppliedIndex() > 2 })
	if got := g.ConfVer(); got != want {
		t.Fatalf("the ConfVer is %d after a restart that replayed the log, and was %d before", got, want)
	}
}

// A group restored from a stored copy stamped with a ConfVer starts from
// that count, whether or not it builds copies itself: here one without
// OpenSnapshot, its state machine already at the copy's index.
func TestAStampedStoredCopyRestoresTheConfVerWithoutOpenSnapshot(t *testing.T) {
	desc := snapfile.Descriptor{Partition: 1, Index: 10, Term: 5, Size: 8, ConfVer: 7, HasConfVer: true}.Marshal()
	st := storedGroup(t, desc)
	sm := &counterSM{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Storage: st, Applied: 10, TickMS: 1,
		Apply: sm.apply, Install: (&installs{}).fn("install"),
		Transport: &recordingTransport{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	if got := g.ConfVer(); got != 7 {
		t.Fatalf("the ConfVer is %d, want the 7 the stored copy carries", got)
	}
}

// An empty learner -- a placeholder -- that never installs its copy holds
// the leader's log at the copy's index, but only while it is a member:
// removing it releases the log at once, long before CopyPinFor.
func TestRemovingAnEmptyLearnerReleasesItsCopyPinAtOnce(t *testing.T) {
	old := CopyPinFor
	CopyPinFor = time.Hour
	t.Cleanup(func() { CopyPinFor = old })
	untilLeadershipHolds(t, func(t *testing.T) bool {
		rig, net := newCopyRig(), newMemNet()
		net.dropSnaps = map[uint64]int{4: 1 << 30}
		o := copyOpts{keep: 16, hold: 100 * time.Millisecond, gcEvery: 20 * time.Millisecond}
		nodes, lead := rig.copyTrio(t, net, o)
		leader := nodes[lead].g
		was := leadershipOf(t, leader)
		propose(t, leader, 50)
		nodes[4] = rig.startNode(t, net, o, 4, nil)
		add, id := raftpb.ConfChangeAddLearnerNode, uint64(4)
		if err := leader.ProposeConfChange(&raftpb.ConfChange{Type: &add, NodeId: &id}); err != nil {
			t.Fatal(err)
		}
		stopWriting := writer(leader)
		defer func() {
			if err := stopWriting(); err != nil {
				t.Error(err)
			}
		}()
		waitFor(t, "a copy to be sent to the learner and fail", func() bool { return net.dropped.Load() > 0 })
		n := rig.open(0).index
		// Held: the learner may yet install it.
		time.Sleep(testkit.Scale(300 * time.Millisecond))
		if first := firstIndex(nodes[lead].st); first > n+1 {
			if !was.heldOn(leader) {
				return true
			}
			t.Fatalf("the log moved to %d past the learner's copy at %d while the learner was a member", first, n)
		}
		remove := raftpb.ConfChangeRemoveNode
		if err := leader.ProposeConfChange(&raftpb.ConfChange{Type: &remove, NodeId: &id}); err != nil {
			t.Fatal(err)
		}
		removed := time.Now()
		testkit.WaitFor(t, 10*time.Second, func() bool { return firstIndex(nodes[lead].st) > n+1 },
			"the log to move past the removed learner's copy at %d", n)
		if !was.heldOn(leader) {
			return true
		}
		t.Logf("released %v after the removal", time.Since(removed).Round(time.Millisecond))
		return false
	})
}

// copyAt is a built copy of index 1 carrying cs.
func copyAt(cs *raftpb.ConfState) *raftpb.Snapshot {
	return &raftpb.Snapshot{
		Data: snapfile.Descriptor{Partition: 1, Index: 1, Term: 1}.Marshal(),
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: cs,
		},
	}
}

// snapTo is the MsgSnap raft sends follower to with snap.
func snapTo(to uint64, snap *raftpb.Snapshot) *raftpb.Message {
	typ := raftpb.MessageType_MsgSnap
	return &raftpb.Message{Type: &typ, From: proto.Uint64(1), To: proto.Uint64(to), Snapshot: snap}
}

// A copy that leaves out the follower it is sent to -- built before that
// follower was added -- is not sent: raft there would ignore it, every
// resend, for ever. It is dropped, and another is asked for. A copy whose
// follower was promoted since still holds it, as a learner, and is sent.
func TestACopyThatLeavesOutItsRecipientIsNotSent(t *testing.T) {
	g := startStored(t, NewMemStorage(), 0, &installs{})
	for _, tc := range []struct {
		name string
		cs   *raftpb.ConfState
		sent bool
	}{
		{"added after the build", &raftpb.ConfState{Voters: []uint64{1}}, false},
		{"promoted after the build", &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{9}}, true},
	} {
		if err := g.do(func(*raft.RawNode) error {
			snap := copyAt(tc.cs)
			g.copies.want = false
			g.copies.ready = &readyCopy{used: time.Now(), snap: snap}
			out := g.copiesSent([]*raftpb.Message{snapTo(9, snap)})
			if got := len(out) == 1; got != tc.sent {
				t.Errorf("%s: sent %v, want %v", tc.name, got, tc.sent)
			}
			if kept := g.copies.ready != nil; kept != tc.sent {
				t.Errorf("%s: the ready copy kept %v, want %v", tc.name, kept, tc.sent)
			}
			if g.copies.want == tc.sent {
				t.Errorf("%s: another copy asked for %v, want %v", tc.name, g.copies.want, !tc.sent)
			}
			delete(g.copies.attempts, 9)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A promotion, or any change that keeps every follower in, does not
// discard the ready copy: it is still offered.
func TestAPromotionDoesNotDiscardTheReadyCopy(t *testing.T) {
	g := startStored(t, NewMemStorage(), 0, &installs{})
	if err := g.do(func(*raft.RawNode) error {
		old := cloneConfState(g.copies.cs)
		old.Learners = append(old.Learners, 9)
		g.copies.cs.Voters = append(g.copies.cs.Voters, 9)
		g.copies.ready = &readyCopy{used: time.Now(), sent: true, snap: copyAt(old)}
		if snap, err := g.copySnapshot(); err != nil || snap == nil {
			t.Errorf("the copy from before learner 9's promotion was not offered: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A build finished after a follower was added leaves that follower out:
// it is not made the ready copy (raft asks again, and another is built).
// One that holds every follower is.
func TestABuildThatLeavesOutAFollowerAddedMeanwhileIsDropped(t *testing.T) {
	g := startStored(t, NewMemStorage(), 0, &installs{})
	for _, tc := range []struct {
		name string
		cs   *raftpb.ConfState
		kept bool
	}{
		{"follower added during the build", &raftpb.ConfState{Voters: []uint64{1}}, false},
		{"follower in the build", &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{9}}, true},
	} {
		if err := g.do(func(rn *raft.RawNode) error {
			if tc.name == "follower added during the build" {
				// The store holds no configuration: this node joins it,
				// then learner 9.
				for _, cc := range []struct {
					typ raftpb.ConfChangeType
					id  uint64
				}{{raftpb.ConfChangeType_ConfChangeAddNode, 1}, {raftpb.ConfChangeType_ConfChangeAddLearnerNode, 9}} {
					rn.ApplyConfChange(&raftpb.ConfChange{Type: &cc.typ, NodeId: &cc.id})
				}
			}
			done := make(chan struct{})
			close(done)
			b := &copyBuild{index: 1, term: 1, cs: tc.cs, began: time.Now()}
			g.copies.build, g.copies.buildDone, g.copies.ready, g.copies.want = b, done, nil, false
			g.copyBuilt(builtCopy{build: b, desc: snapfile.Descriptor{Partition: 1, Index: 1, Term: 1}.Marshal()})
			if kept := g.copies.ready != nil; kept != tc.kept {
				t.Errorf("%s: made the ready copy %v, want %v", tc.name, kept, tc.kept)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
