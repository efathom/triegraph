package raftx

import (
	"context"
	"errors"
	"log"
	"slices"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/snapfile"
)

// CopyPinFor bounds how long one copy holds the leader's log: a build, or
// a send of a copy to one follower, pins the log at the copy's index for at
// most this long after it began. It is a variable so tests can shorten it.
var CopyPinFor = 30 * time.Minute

// SnapshotBuild is one copy of a state machine being built, as
// GroupConfig.OpenSnapshot opened it.
type SnapshotBuild interface {
	// Write writes the copy and returns its descriptor. It runs on its own
	// goroutine, with a context whose deadline is CopyPinFor, and must
	// return once the context ends. Whatever it returns, the build holds
	// nothing afterwards.
	Write(ctx context.Context) (desc []byte, err error)
	// Abort abandons a build whose Write has not returned: the group
	// stopped, or stopped leading. It may be called while Write runs, and
	// must make it return promptly.
	Abort()
}

// ErrCopyNotYet is OpenSnapshot's answer when the state machine cannot be
// copied yet but soon will be. The group asks again after copyNotYetWait.
// That is not a failed build, so it does not back the builds off; raft is
// told the snapshot is temporarily unavailable meanwhile, as for any copy
// still to come.
var ErrCopyNotYet = errors.New("raftx: the state machine cannot be copied yet")

// copyNotYetWait is how soon a copy refused with ErrCopyNotYet is opened
// again.
const copyNotYetWait = 100 * time.Millisecond

// copyNotYetLogEvery is how often a group logs that its copy is not ready
// yet, while it is not.
const copyNotYetLogEvery = time.Minute

// copyRetryMin and copyRetryMax bound the wait after a failed build before
// the next: a build that fails at once, for want of disk space say, is not
// retried on every heartbeat.
const (
	copyRetryMin = time.Second
	copyRetryMax = time.Minute
)

// copies is a group's on-demand copies, while it leads. Loop goroutine
// only, except builtc, which the build goroutine sends on.
//
// A copy is built only when raft asks for a snapshot to send and no copy
// it holds is still usable, and only one is built at a time: two builds of
// the same index would write the same file. A built copy is reused for
// every follower that needs one while the log still reaches back to it.
//
// The log is pinned at a copy's index from the moment it is opened until
// the follower it was sent to has installed it, so that the follower can
// be caught up from the log afterwards. raft's own record of a snapshot in
// flight is no use for that: the transport reports the snapshot sent once
// it is delivered, raft then forgets it, and the follower may take minutes
// more to install it. So each send is recorded here as an attempt, and
// pins until the follower acknowledges the copy's index, the follower
// leaves, this node stops leading, or CopyPinFor passes from when the
// follower first needed the copy. A failed send does not end the attempt,
// and a resend does not restart its time: a follower that fails every send
// -- its disk full, its receive stalling -- would otherwise hold the log
// for ever, and one that fails once would lose the log between the failure
// and the resend, and need a new copy.
//
// A follower whose copy's time runs out without an install is backed off:
// for CopyPinFor, doubling on each further expiry up to copyBackoffMax
// times that, it is sent nothing from the copy it failed and no build is
// started for it. A failing follower would otherwise cost a whole build of
// the partition every CopyPinFor. A copy built for another follower meanwhile
// is shared with it. The backoff ends when it installs, leaves, or this node
// stops leading.
type copies struct {
	// build is the build in progress, or one abandoned whose Write has not
	// returned yet: no other starts until it has.
	build *copyBuild
	// ready is the newest built copy, pinned until it is first sent.
	ready *readyCopy
	// want says raft asked for a snapshot that no ready copy could answer.
	want bool
	// notYetLogged is when an ErrCopyNotYet refusal was last logged.
	notYetLogged time.Time
	// attempts are the copies sent to each follower, by follower: the
	// newest copy each was sent, kept after its time is up so that a resend
	// of the same copy does not pin again.
	attempts map[uint64]copyAttempt
	// backoffs are the followers whose last copy expired uninstalled.
	backoffs map[uint64]copyBackoff
	// retryAt is when a build may start after a failed one, and backoff
	// the wait after the next failure.
	retryAt time.Time
	backoff time.Duration
	// builtc carries a build's result from its goroutine back to the loop.
	// It is not reqc: the loop stops by waiting for the build goroutine,
	// which must never be blocked handing its result to that same loop.
	// One build at a time, so a buffer of one never blocks the send.
	builtc chan builtCopy
	// buildDone is closed when the build goroutine has returned; nil when
	// none is running.
	buildDone chan struct{}
	// replayed is the applied index the store recorded at startup: until
	// the state machine has replayed to it, the persisted ConfState may be
	// ahead of what is applied, so no copy is opened.
	replayed uint64
	// cs is the ConfState in force at the last applied entry.
	cs *raftpb.ConfState
}

type copyBuild struct {
	index, term uint64
	cs          *raftpb.ConfState
	confVer     uint64 // the group's ConfVer at index
	stamp       bool   // confVer is exact, not provisional: the copy carries it
	b           SnapshotBuild
	began       time.Time
	cancel      context.CancelFunc
	abandoned   bool
}

type readyCopy struct {
	snap  *raftpb.Snapshot
	began time.Time // when its build began
	// used is when it was built or last sent: see copySnapshot.
	used time.Time
	sent bool
}

type copyAttempt struct {
	index uint64
	// began is when the follower first needed the copy: the start of the
	// copy's build if it was built for this send, otherwise the first send.
	began time.Time
	// expired says its time ran out, uninstalled, and the follower was
	// backed off for it.
	expired bool
}

// pins says whether the attempt still holds the log.
func (a copyAttempt) pins(now time.Time) bool {
	return !a.expired && now.Sub(a.began) < CopyPinFor
}

// copyBackoffMax caps a follower's backoff, in multiples of CopyPinFor:
// CopyPinFor, then twice that from then on. A dead follower then costs a
// build about once an hour, and one that has recovered waits no longer.
const copyBackoffMax = 2

type copyBackoff struct {
	wait  time.Duration // the backoff just begun; the next doubles it
	until time.Time
}

type builtCopy struct {
	build *copyBuild
	desc  []byte
	err   error
}

func newCopies() copies {
	return copies{
		attempts: map[uint64]copyAttempt{}, backoffs: map[uint64]copyBackoff{},
		builtc: make(chan builtCopy, 1),
	}
}

// copySnapshot is sendable.Snapshot for a group that builds copies: the
// newest built copy, if the log still reaches back to it; otherwise none
// yet, and a build is asked for. raft asks again on the follower's next
// heartbeat response. Loop goroutine (raft calls it while stepping).
func (g *Group) copySnapshot() (*raftpb.Snapshot, error) {
	c := &g.copies
	if r := c.ready; r != nil && time.Since(r.used) >= snapfile.UnusedAfter/2 {
		// Its file may be gone: the copy directory deletes a copy nobody
		// has opened for UnusedAfter, and a send is what opens it. On an
		// idle partition the log would reach back to it for ever, and
		// every send of it fail. Forgotten well before then, it is built
		// afresh when next needed.
		c.ready = nil
	}
	if r := c.ready; r != nil {
		if first, err := g.st.FirstIndex(); err == nil && r.snap.GetMetadata().GetIndex()+1 >= first {
			return proto.Clone(r.snap).(*raftpb.Snapshot), nil
		}
	}
	c.want = true
	return nil, raft.ErrSnapshotTemporarilyUnavailable
}

// maybeOpenCopy opens the copy raft asked for, if none is being built. It
// runs between Readys, when every entry handed out has been applied, so the
// last applied index is a point between entries. Loop goroutine only.
func (g *Group) maybeOpenCopy() {
	c := &g.copies
	if !c.want || c.build != nil || g.cfg.OpenSnapshot == nil {
		return
	}
	now := time.Now()
	index := g.applied.Load()
	if now.Before(c.retryAt) || index == 0 || index < c.replayed ||
		g.rn.BasicStatus().RaftState != raft.StateLeader {
		return
	}
	c.want = false
	if !g.copyNeeded(now) {
		return // only backed-off followers asked
	}
	// The log is never truncated past applied, so its term is still there.
	term, err := g.st.Term(index)
	if err != nil {
		g.copyFailed(now, "read the term at %d: %v", index, err)
		return
	}
	cs := cloneConfState(c.cs)
	b, err := g.cfg.OpenSnapshot(index, term, cs)
	if errors.Is(err, ErrCopyNotYet) {
		// Asked again soon, and not a failure: the backoff is for builds
		// that fail, and counting this as one would push the real build
		// out by up to copyRetryMax. Still wanted, so that it is opened
		// again whether or not raft asks in the meantime.
		c.want = true
		c.retryAt = now.Add(copyNotYetWait)
		// Logged, but at most once a minute: it is retried ten times a
		// second, and a copy waiting on it must be visible without the
		// log filling with it.
		if now.Sub(c.notYetLogged) >= copyNotYetLogEvery {
			c.notYetLogged = now
			log.Printf("raftx: partition %d: a follower needs a copy at %d, and none can be built yet: %v; "+
				"asking again every %v", g.cfg.PartitionID, index, err, copyNotYetWait)
		}
		return
	}
	if err != nil {
		g.copyFailed(now, "open a copy at %d: %v", index, err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), CopyPinFor)
	build := &copyBuild{index: index, term: term, cs: cs, confVer: g.ConfVer(), stamp: !g.ConfVerProvisional(), b: b, began: now, cancel: cancel}
	// A new build supersedes the ready copy, which the log no longer
	// reaches or raft would have been sent it: its pin moves here.
	c.build, c.ready = build, nil
	c.buildDone = make(chan struct{})
	go func(done chan struct{}) {
		defer close(done)
		desc, err := b.Write(ctx)
		cancel()
		c.builtc <- builtCopy{build: build, desc: desc, err: err}
	}(c.buildDone)
	log.Printf("raftx: partition %d: building a copy at %d (term %d) for a follower behind the log",
		g.cfg.PartitionID, index, term)
	g.pinLog()
}

// copyNeeded says whether a follower the log no longer reaches is not
// backed off: raft asks for a copy without saying for whom, and one for a
// backed-off follower is not built.
func (g *Group) copyNeeded(now time.Time) bool {
	first, err := g.raftFirstIndex()
	if err != nil {
		return true
	}
	needed := false
	g.rn.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
		if id == g.cfg.Self || pr.Next >= first {
			return
		}
		if b, ok := g.copies.backoffs[id]; !ok || !now.Before(b.until) {
			needed = true
		}
	})
	return needed
}

// copyBuilt takes a build's result. Loop goroutine only.
func (g *Group) copyBuilt(r builtCopy) {
	c := &g.copies
	if r.build != c.build {
		return
	}
	<-c.buildDone
	c.build, c.buildDone = nil, nil
	now := time.Now()
	switch {
	case r.build.abandoned:
		// Aborted when it was abandoned; the result is nobody's.
	case r.err != nil:
		g.copyFailed(now, "build the copy at %d: %v", r.build.index, r.err)
	case g.leftOutOfCopy(r.build.cs) != 0:
		// A follower was added while it was built: the copy leaves it
		// out, and raft ignores a snapshot that does. Built again under
		// the configuration that has it; a promotion, or a removal, keeps
		// every follower in and the copy with it.
		log.Printf("raftx: partition %d: the copy at %d leaves out follower %d, added while it was built; "+
			"building another", g.cfg.PartitionID, r.build.index, g.leftOutOfCopy(r.build.cs))
		c.want = true
	default:
		// raft kept asking while the copy was built; the copy is the
		// answer, and it gets it when it next asks.
		c.want = false
		c.backoff = 0
		// A provisional count is never spread: the copy carries none, and
		// the replica it fills marks its own provisional.
		if r.build.stamp {
			r.desc = g.withConfVer(r.desc, r.build.index, r.build.confVer)
		}
		c.ready = &readyCopy{
			snap: &raftpb.Snapshot{
				Data: r.desc,
				Metadata: &raftpb.SnapshotMetadata{
					Index: proto.Uint64(r.build.index), Term: proto.Uint64(r.build.term),
					ConfState: r.build.cs,
				},
			},
			began: r.build.began,
			used:  now,
		}
		log.Printf("raftx: partition %d: copy at %d built in %v", g.cfg.PartitionID,
			r.build.index, now.Sub(r.build.began).Round(time.Millisecond))
	}
	g.pinLog()
}

// withConfVer stamps a copy's descriptor with the group's ConfVer at its
// index, so that the replica it fills takes it as its own (see
// Group.ConfVer). It is stamped here, not by the state machine that built
// the copy, because the count is the group's. Anything not a descriptor is
// returned as it is; so is a descriptor that does not parse, which is
// logged as an error: the replica it fills keeps its own count.
func (g *Group) withConfVer(desc []byte, index, confVer uint64) []byte {
	if !snapfile.IsDescriptor(desc) {
		return desc
	}
	d, err := snapfile.ParseDescriptor(desc)
	if err != nil {
		log.Printf("raftx: partition %d: ERROR: the copy at %d has a descriptor that does not parse, "+
			"and is sent without the ConfVer %d: %v", g.cfg.PartitionID, index, confVer, err)
		return desc
	}
	d.ConfVer, d.HasConfVer = confVer, true
	return d.Marshal()
}

// carriedConfVer is the ConfVer a snapshot's payload carries, if it is a
// copy's descriptor stamped with one.
func carriedConfVer(data []byte) (uint64, bool) {
	if !snapfile.IsDescriptor(data) {
		return 0, false
	}
	d, err := snapfile.ParseDescriptor(data)
	if err != nil || !d.HasConfVer {
		return 0, false
	}
	return d.ConfVer, true
}

// copyFailed logs a failed build and delays the next.
func (g *Group) copyFailed(now time.Time, format string, args ...any) {
	c := &g.copies
	c.backoff = min(max(2*c.backoff, copyRetryMin), copyRetryMax)
	c.retryAt = now.Add(c.backoff)
	log.Printf("raftx: partition %d: "+format+"; the next copy waits %v",
		append(append([]any{g.cfg.PartitionID}, args...), c.backoff)...)
}

// copiesSent records each copy in msgs as an attempt on its follower,
// before the messages leave, and returns msgs without the copies to
// followers backed off from them. raft is told those failed, and asks
// again. Loop goroutine only.
func (g *Group) copiesSent(msgs []*raftpb.Message) []*raftpb.Message {
	if g.cfg.OpenSnapshot == nil || !slices.ContainsFunc(msgs, func(m *raftpb.Message) bool {
		return m.GetType() == raftpb.MsgSnap
	}) {
		return msgs // the common case, on every Ready, without a copy of msgs
	}
	c := &g.copies
	now := time.Now()
	out := msgs[:0:0]
	for _, m := range msgs {
		if m.GetType() != raftpb.MsgSnap {
			out = append(out, m)
			continue
		}
		to, index := m.GetTo(), m.GetSnapshot().GetMetadata().GetIndex()
		if !inSnapshotConf(m.GetSnapshot().GetMetadata().GetConfState(), to) {
			// Built before the follower was added. raft ignores a
			// snapshot that leaves out its recipient -- every resend of
			// it, for ever -- so it is not sent: the ready copy is
			// dropped, raft is told the send failed and asks again, and
			// a copy is built under the configuration that has it.
			if r := c.ready; r != nil && r.snap.GetMetadata().GetIndex() == index {
				c.ready = nil
			}
			c.want = true
			log.Printf("raftx: partition %d: the copy at %d leaves out follower %d, added since; building another",
				g.cfg.PartitionID, index, to)
			g.ReportSnapshotFailure(to)
			continue
		}
		a, ok := c.attempts[to]
		switch {
		case ok && a.index == index && !a.expired:
			// A resend: its time runs from the first.
		case ok && a.index == index && now.Before(c.backoffs[to].until):
			// The copy it failed, while backed off from it.
			g.ReportSnapshotFailure(to)
			continue
		case ok && a.index == index:
			// Backed off and tried again: the copy pins afresh.
			c.attempts[to] = copyAttempt{index: index, began: now}
		default:
			began := now
			if r := c.ready; r != nil && r.snap.GetMetadata().GetIndex() == index && !r.sent {
				// The copy's first send is to a follower it was built for,
				// which needed it from when the build began.
				began = r.began
			}
			c.attempts[to] = copyAttempt{index: index, began: began}
		}
		if r := c.ready; r != nil && r.snap.GetMetadata().GetIndex() == index {
			r.sent = true // the attempt pins it from here
			r.used = now
		}
		out = append(out, m)
	}
	return out
}

// copyReported notes that a send of the ready copy to follower to has
// ended, delivered or not: the transfer held the copy's file open until
// now, so the file's idle time starts here, and so does the ready copy's
// (see copySnapshot). A long transfer that fails is then resent from the
// same copy, resuming where it stopped, rather than rebuilt. Loop
// goroutine only.
func (g *Group) copyReported(to uint64) {
	c := &g.copies
	if a, ok := c.attempts[to]; ok && c.ready != nil && c.ready.snap.GetMetadata().GetIndex() == a.index {
		c.ready.used = time.Now()
	}
}

// copyPin is the lowest index a copy in flight needs the log to keep, and
// drops the attempts that no longer pin. Loop goroutine only, while
// leading.
func (g *Group) copyPin(now time.Time) uint64 {
	c := &g.copies
	pin := NoPin
	if b := c.build; b != nil && !b.abandoned && now.Sub(b.began) < CopyPinFor {
		pin = min(pin, b.index)
	}
	if r := c.ready; r != nil && !r.sent && now.Sub(r.began) < CopyPinFor {
		pin = min(pin, r.snap.GetMetadata().GetIndex())
	}
	if len(c.attempts) == 0 && len(c.backoffs) == 0 {
		return pin
	}
	match := map[uint64]uint64{}
	g.rn.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
		match[id] = pr.Match
	})
	for id, a := range c.attempts {
		m, ok := match[id]
		if !ok || m >= a.index {
			// Installed, or gone: its backoff ends too.
			delete(c.attempts, id)
			delete(c.backoffs, id)
			continue
		}
		if a.pins(now) {
			pin = min(pin, a.index)
			continue
		}
		if !a.expired {
			a.expired = true
			c.attempts[id] = a
			wait := CopyPinFor
			if b, ok := c.backoffs[id]; ok {
				wait = min(2*b.wait, copyBackoffMax*CopyPinFor)
			}
			c.backoffs[id] = copyBackoff{wait: wait, until: now.Add(wait)}
			log.Printf("raftx: partition %d: follower %d has not installed the copy at %d in %v; "+
				"no copy is built for it for %v", g.cfg.PartitionID, id, a.index, CopyPinFor, wait)
		}
	}
	// A follower that left with no attempt on record leaves its backoff.
	for id := range c.backoffs {
		if _, ok := match[id]; !ok {
			delete(c.backoffs, id)
		}
	}
	return pin
}

// copiesNotLeading abandons what only a leader has: a build in progress is
// aborted, and the attempts are forgotten. A built copy is kept, unpinned,
// for this node's next term as leader. Loop goroutine only.
func (g *Group) copiesNotLeading() {
	c := &g.copies
	c.want = false
	clear(c.attempts)
	clear(c.backoffs)
	if r := c.ready; r != nil {
		r.sent = true
	}
	g.abandonBuild()
}

// abandonBuild aborts a build in progress. Its goroutine still reports
// back, and no other build starts until it has.
func (g *Group) abandonBuild() {
	if b := g.copies.build; b != nil && !b.abandoned {
		b.abandoned = true
		b.cancel()
		b.b.Abort()
		log.Printf("raftx: partition %d: copy at %d abandoned", g.cfg.PartitionID, b.index)
	}
}

// stopCopies runs as the loop exits: a build in progress is aborted, and
// its goroutine waited for, so that none outlives the group.
func (g *Group) stopCopies() {
	g.abandonBuild()
	if done := g.copies.buildDone; done != nil {
		<-done
	}
}

// cloneConfState copies cs, nil reading as empty.
func cloneConfState(cs *raftpb.ConfState) *raftpb.ConfState {
	if cs == nil {
		return &raftpb.ConfState{}
	}
	return proto.Clone(cs).(*raftpb.ConfState)
}

// inSnapshotConf reports whether raft on id takes a snapshot carrying cs:
// it restores one only if id is among its voters, learners or outgoing
// voters.
func inSnapshotConf(cs *raftpb.ConfState, id uint64) bool {
	return slices.Contains(cs.GetVoters(), id) || slices.Contains(cs.GetLearners(), id) ||
		slices.Contains(cs.GetVotersOutgoing(), id)
}

// leftOutOfCopy is a follower this group sends to that a copy carrying cs
// would leave out, 0 for none. Loop goroutine only.
func (g *Group) leftOutOfCopy(cs *raftpb.ConfState) uint64 {
	var out uint64
	g.rn.WithProgress(func(id uint64, _ raft.ProgressType, _ tracker.Progress) {
		if out == 0 && id != g.cfg.Self && !inSnapshotConf(cs, id) {
			out = id
		}
	})
	return out
}
