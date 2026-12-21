package pd

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/rpc"
)

func TestBootstrapIsIdempotent(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}}},
	}
	first, err := srv.Bootstrap(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetAlready() {
		t.Error("the first bootstrap reported the cluster was already bootstrapped")
	}
	second, err := srv.Bootstrap(ctx, req)
	if err != nil {
		t.Fatalf("a retried bootstrap failed: %v — a supervisor restart must not be an error", err)
	}
	if !second.GetAlready() {
		t.Error("the second bootstrap did not report `already`")
	}
	if len(second.GetPartitions()) != 1 {
		t.Errorf("the retry returned %d partitions, want the existing 1", len(second.GetPartitions()))
	}
}

// A follower must refuse AND say who to ask.
func TestNonLeaderRedirects(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	n.stepDownForTest()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := srv.Tso(ctx, &rpc.TsoRequest{Count: 1})
	if err == nil {
		t.Fatal("a non-leader served a timestamp")
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("code = %s, want FailedPrecondition", status.Code(err))
	}
	if !strings.Contains(err.Error(), "leader") {
		t.Errorf("the error does not name a leader: %v", err)
	}
}

func TestTsoRejectsAnAbsurdCount(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := srv.Tso(ctx, &rpc.TsoRequest{Count: 0}); err == nil {
		t.Error("a zero-count lease was accepted")
	}
	if _, err := srv.Tso(ctx, &rpc.TsoRequest{Count: MaxLogical + 2}); err == nil {
		t.Error("a lease larger than one millisecond was accepted")
	}
}

func TestGetDirectoryReturnsWhatWasBootstrapped(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}}},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := srv.GetDirectory(ctx, &rpc.GetDirectoryRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetStores()) != 2 || len(got.GetPartitions()) != 1 {
		t.Errorf("directory = %d stores, %d partitions", len(got.GetStores()), len(got.GetPartitions()))
	}
	if got.GetPartitions()[0].GetConfVer() == 0 {
		t.Error("the bootstrapped partition has no epoch")
	}
}

func pdTestCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), 10*time.Second)
}

// heartbeatAs sends one bare heartbeat from store id with incarnation inc.
func heartbeatAs(ctx context.Context, srv *Server, id, inc uint64) error {
	_, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
		Store: &rpc.StorePb{Id: id, Addr: "s", Incarnation: inc},
	})
	return err
}

// A store whose data directory was wiped comes back with a new incarnation
// under its old id. Its empty raftdb has lost the votes raft recorded under
// that id, so PD must refuse it, and keep refusing a store that sends none.
func TestAWipedStoreUnderItsOldIDIsRefused(t *testing.T) {
	srv := NewServer(singlePD(t))
	ctx, cancel := pdTestCtx(t)
	defer cancel()

	const a, b = 0xA1, 0xB2
	if err := heartbeatAs(ctx, srv, 4, a); err != nil {
		t.Fatal(err)
	}
	want := "pd: store 4 was re-created with an empty data directory; give it a new id"
	for _, inc := range []uint64{b, 0} {
		err := heartbeatAs(ctx, srv, 4, inc)
		if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), want) {
			t.Errorf("a heartbeat from store 4 with incarnation %#x = %v, want PermissionDenied %q", inc, err, want)
		}
	}
	if err := heartbeatAs(ctx, srv, 4, a); err != nil {
		t.Errorf("the store's own incarnation was refused: %v", err)
	}
	if got := srv.n.State().Directory().Stores[4].Incarnation; got != a {
		t.Errorf("PD holds incarnation %#x for store 4, want %#x", got, a)
	}
}

// A store registered before incarnations existed sends 0; PD takes the
// first non-zero one it sees after that, and only then refuses others.
func TestAStoreFromBeforeIncarnationsAdoptsItsFirst(t *testing.T) {
	srv := NewServer(singlePD(t))
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	for _, inc := range []uint64{0, 0, 7} {
		if err := heartbeatAs(ctx, srv, 4, inc); err != nil {
			t.Fatalf("heartbeat with incarnation %d: %v", inc, err)
		}
	}
	if err := heartbeatAs(ctx, srv, 4, 8); status.Code(err) != codes.PermissionDenied {
		t.Errorf("a second incarnation after the first = %v, want PermissionDenied", err)
	}
}

// A store down for longer than StoreRetireAfter is retired, and its id is
// refused from then on.
func TestADeadStoreIsRetired(t *testing.T) {
	clock := &fixedClock{}
	clock.ms.Store(net3Epoch)
	n := singlePDWith(t, func(c *Config) {
		c.Clock = clock
		c.Timeouts = Timeouts{Disconnect: 500 * time.Millisecond, Down: 2 * time.Second}
		c.StoreRetireAfter = time.Second
	})
	srv := NewServer(n)
	ctx, cancel := pdTestCtx(t)
	defer cancel()

	for _, id := range []uint64{4, 5} {
		if err := heartbeatAs(ctx, srv, id, 100+id); err != nil {
			t.Fatal(err)
		}
	}
	state := func(id uint64) StoreState {
		return n.State().Directory().Stores[id].StateAt(n.now(), n.cfg.Timeouts)
	}
	// Down, but not for StoreRetireAfter yet: kept.
	clock.ms.Add(2500)
	if err := heartbeatAs(ctx, srv, 5, 105); err != nil {
		t.Fatal(err)
	}
	if got := state(4); got != StoreDown {
		t.Fatalf("store 4 is %v half a second into Down, want down", got)
	}
	clock.ms.Add(1000)
	if err := heartbeatAs(ctx, srv, 5, 105); err != nil {
		t.Fatal(err)
	}
	if got := state(4); got != StoreTombstone {
		t.Fatalf("store 4 is %v after StoreRetireAfter, want tombstone", got)
	}
	if got := state(5); got != StoreUp {
		t.Errorf("store 5, heartbeating, is %v", got)
	}
	// Idempotent: another pass leaves it as it is.
	if err := heartbeatAs(ctx, srv, 5, 105); err != nil {
		t.Fatal(err)
	}
	err := heartbeatAs(ctx, srv, 4, 104)
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("a heartbeat from retired store 4 = %v, want PermissionDenied", err)
	}
	if got := state(4); got != StoreTombstone {
		t.Errorf("store 4 is %v after its refused heartbeat, want tombstone", got)
	}
}

// An operator's drain outranks the retirement timeout: a store being
// drained is never retired from under it.
func TestADrainingStoreIsNotRetired(t *testing.T) {
	d := NewDirectory()
	now := time.UnixMilli(net3Epoch)
	d.Stores[4] = &Store{ID: 4, LastHeartbeat: now.Add(-24 * time.Hour), Explicit: StoreOffline}
	d.Stores[5] = &Store{ID: 5, LastHeartbeat: now.Add(-24 * time.Hour)}
	d.Stores[6] = &Store{ID: 6, LastHeartbeat: now.Add(-24 * time.Hour), Explicit: StoreTombstone}
	d.Stores[7] = &Store{ID: 7, LastHeartbeat: now.Add(-31 * time.Minute)}
	s := NewScheduler(SchedulerConfig{})
	s.RetireDue(d, now.Add(-24*time.Hour), 1) // led for a day
	if got := s.RetireDue(d, now, 1); !slices.Equal(got, []uint64{5}) {
		t.Errorf("RetireDue = %v, want [5]: not the drained 4, the retired 6, or 7 down for a minute", got)
	}
}

// A PD that has only just started leading has not heard from anyone yet:
// every store's last heartbeat is as old as the PD outage, and none of
// them is retired for it.
func TestANewPDLeaderRetiresNoStoreForItsOwnAbsence(t *testing.T) {
	d := NewDirectory()
	now := time.UnixMilli(net3Epoch)
	d.Stores[5] = &Store{ID: 5, LastHeartbeat: now.Add(-24 * time.Hour)}
	s := NewScheduler(SchedulerConfig{})
	if got := s.RetireDue(d, now, 7); len(got) != 0 {
		t.Errorf("a leader of one moment retired %v", got)
	}
	later := now.Add(time.Hour)
	if got := s.RetireDue(d, later, 7); !slices.Equal(got, []uint64{5}) {
		t.Errorf("after an hour of leading, RetireDue = %v, want [5]", got)
	}
	if got := s.RetireDue(d, later, 8); len(got) != 0 {
		t.Errorf("a new term retired %v at once", got)
	}
}

// An identity-only heartbeat judges and records the store, and nothing
// else: it hands out no operator, so the one PD has for the store is still
// there for its next full heartbeat.
func TestAnIdentityOnlyHeartbeatPlansNothing(t *testing.T) {
	srv := NewServer(singlePD(t))
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}, {Id: 3, Addr: "s3"}},
		// Two voters where the policy wants three: there is a repair to
		// plan, and its first step, CREATE_REPLICA, is store 3's to run.
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}, Leader: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	only := &rpc.StoreHeartbeatRequest{Store: &rpc.StorePb{Id: 3, Addr: "s3", Incarnation: 5}, IdentityOnly: true}
	resp, err := srv.StoreHeartbeat(ctx, only)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetOperators()) != 0 {
		t.Errorf("an identity-only heartbeat handed out %v", resp.GetOperators())
	}
	if got := srv.n.State().Directory().Stores[3].Incarnation; got != 5 {
		t.Errorf("incarnation after an identity-only heartbeat = %d, want 5", got)
	}
	only.Store.Incarnation = 6
	if _, err := srv.StoreHeartbeat(ctx, only); status.Code(err) != codes.PermissionDenied {
		t.Errorf("an identity-only heartbeat with another incarnation = %v, want PermissionDenied", err)
	}
	resp, err = srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{Store: &rpc.StorePb{Id: 3, Addr: "s3", Incarnation: 5}})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetOperators()) == 0 {
		t.Error("the full heartbeat after it got no operator: the identity-only one used it up")
	}
}

// A heartbeat's entries say what the store holds of each partition: a
// placeholder, a replica running with data, or a stopped one, which is
// neither. The add sequence is judged on these, so they are replicated
// with the store, and a PD that takes over has them.
func TestAHeartbeatRecordsWhatTheStoreHolds(t *testing.T) {
	srv := NewServer(singlePD(t))
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
		Store: &rpc.StorePb{Id: 4, Addr: "s4"},
		Partitions: []*rpc.PartitionMetaPb{
			{Id: 1, Placeholder: true}, {Id: 2}, {Id: 3, Stopped: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	st := srv.n.State().Directory().Stores[4]
	if !slices.Equal(st.Placeholders, []uint32{1}) || !slices.Equal(st.Filled, []uint32{2}) {
		t.Fatalf("placeholders %v, filled %v; want [1] and [2]", st.Placeholders, st.Filled)
	}
	if back := pbToStore(storeToPb(st)); !slices.Equal(back.Placeholders, []uint32{1}) || !slices.Equal(back.Filled, []uint32{2}) {
		t.Fatalf("round trip: placeholders %v, filled %v", back.Placeholders, back.Filled)
	}
}

// The leader's heartbeat carries its log progress to the scheduler: only
// the replica the directory has as leader, at the directory's conf_ver or
// past it. A follower's word, or a deposed leader's that still believes
// it leads, does not overwrite it.
func TestALeaderHeartbeatReportsLearnerProgress(t *testing.T) {
	srv := NewServer(singlePD(t))
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}, Leader: 1, ConfVer: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	beat := func(store, leader, confVer, commit, match uint64) {
		t.Helper()
		if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store: &rpc.StorePb{Id: store, Addr: fmt.Sprintf("s%d", store)},
			Partitions: []*rpc.PartitionMetaPb{{
				Id: 1, Voters: []uint64{1, 2}, Learners: []uint64{4}, Leader: leader, ConfVer: confVer,
				Commit: commit, LearnerMatch: map[uint64]uint64{4: match},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	want := func(commit, match uint64) {
		t.Helper()
		srv.n.sched.mu.Lock()
		pr := srv.n.sched.progress[1]
		srv.n.sched.mu.Unlock()
		if pr.commit != commit || pr.match[4] != match {
			t.Fatalf("progress = %+v, want commit %d and learner 4 at %d", pr, commit, match)
		}
	}
	beat(1, 1, 3, 100, 90)
	want(100, 90)
	beat(2, 1, 3, 999, 1) // a follower's
	want(100, 90)
	beat(1, 1, 2, 999, 1) // below the directory's conf_ver
	want(100, 90)
	// Leadership moves to 2. Its first report names it leader in the
	// directory; from then on its progress is taken, and 1's is not.
	beat(2, 2, 4, 200, 150)
	beat(2, 2, 4, 210, 160)
	want(210, 160)
	beat(1, 1, 4, 999, 1) // deposed, and does not know it yet
	want(210, 160)
}

// A store down past the retirement timer that is still a voter, or a
// learner, of a partition is not retired: its copies may be the only ones
// (a maintenance window that outlasts the timer). It stays Down until
// repair has moved them off it, and is retired then.
func TestADownStoreStillHoldingReplicasIsNotRetired(t *testing.T) {
	now := time.UnixMilli(net3Epoch)
	d := NewDirectory()
	for id := uint64(1); id <= 5; id++ {
		d.Stores[id] = &Store{ID: id, LastHeartbeat: now.Add(-24 * time.Hour)}
	}
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}, Leader: 1, ConfVer: 4}
	d.Partitions[2] = PartitionMeta{ID: 2, Voters: []uint64{1, 3, 5}, Learners: []uint64{4}, Leader: 1, ConfVer: 4}
	s := NewScheduler(SchedulerConfig{})
	s.RetireDue(d, now.Add(-24*time.Hour), 1) // led for a day
	if got := s.RetireDue(d, now, 1); len(got) != 0 {
		t.Fatalf("RetireDue = %v, want none: every down store still holds a replica", got)
	}
	// Repair moved store 2's voter and store 4's learner off them.
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 3, 5}, Leader: 1, ConfVer: 7}
	d.Partitions[2] = PartitionMeta{ID: 2, Voters: []uint64{1, 3, 5}, Leader: 1, ConfVer: 5}
	if got := s.RetireDue(d, now, 1); !slices.Equal(got, []uint64{2, 4}) {
		t.Errorf("RetireDue = %v, want [2 4]: emptied by repair", got)
	}
}

// Repair removes a learner whose store is down, as it removes a dead
// voter: nothing else would, and the store could never be retired.
func TestALearnerOnADownStoreIsRemoved(t *testing.T) {
	now := time.UnixMilli(net3Epoch)
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3}})
	p := d.Partitions[1]
	p.Learners = []uint64{4}
	d.Partitions[1] = p
	d.Stores[4].LastHeartbeat = now.Add(-DefaultTimeouts().Down - time.Minute)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	wantOp(t, s.Plan(d, now), rpc.Operator_REMOVE_LEARNER, 4, 1)
}

// An operator may retire a store that still holds replicas, by hand: it is
// refused from then on, whatever it holds.
func TestAStoreCanBeForceRetired(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}, Leader: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ForceRetireStore(ctx, &rpc.ForceRetireStoreRequest{StoreId: 9}); status.Code(err) != codes.NotFound {
		t.Errorf("force-retiring unknown store 9 = %v, want NotFound", err)
	}
	// Just bootstrapped, store 2 is Up to PD: confirmed as live (see
	// TestForceRetiringALiveStoreNeedsConfirming for the refusal).
	resp, err := srv.ForceRetireStore(ctx, &rpc.ForceRetireStoreRequest{StoreId: 2, Live: true})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(resp.GetHeldPartitions(), []uint32{1}) {
		t.Errorf("held partitions = %v, want [1]: the retirement is reported as dangerous", resp.GetHeldPartitions())
	}
	if got := n.State().Directory().Stores[2].Explicit; got != StoreTombstone {
		t.Fatalf("store 2 is %v after a force-retire, want tombstone", got)
	}
	if err := heartbeatAs(ctx, srv, 2, 0); status.Code(err) != codes.PermissionDenied {
		t.Errorf("a heartbeat from force-retired store 2 = %v, want PermissionDenied", err)
	}
}

// A heartbeat response carries PD's add timeout, so a store drops a stale
// placeholder by PD's clock for adds, not a guess.
func TestAHeartbeatCarriesTheAddTimeout(t *testing.T) {
	srv := NewServer(singlePDWith(t, func(c *Config) { c.AddTimeout = 45 * time.Minute }))
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	resp, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{Store: &rpc.StorePb{Id: 4, Addr: "s"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := time.Duration(resp.GetAddTimeoutMs()) * time.Millisecond; got != 45*time.Minute {
		t.Errorf("add timeout in the response = %v, want 45m", got)
	}
}

// A store PD sees as Up or Disconnected is alive, as far as PD knows: a
// force-retire of one is refused unless the operator confirms it (live).
func TestForceRetiringALiveStoreNeedsConfirming(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	if err := heartbeatAs(ctx, srv, 4, 104); err != nil {
		t.Fatal(err)
	}
	_, err := srv.ForceRetireStore(ctx, &rpc.ForceRetireStoreRequest{StoreId: 4})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("force-retiring live store 4 = %v, want FailedPrecondition", err)
	}
	if got := n.State().Directory().Stores[4].Explicit; got == StoreTombstone {
		t.Fatal("a refused force-retire retired the store")
	}
	if _, err := srv.ForceRetireStore(ctx, &rpc.ForceRetireStoreRequest{StoreId: 4, Live: true}); err != nil {
		t.Fatalf("a confirmed force-retire of a live store: %v", err)
	}
	if got := n.State().Directory().Stores[4].Explicit; got != StoreTombstone {
		t.Fatalf("store 4 is %v after a confirmed force-retire, want tombstone", got)
	}
}
