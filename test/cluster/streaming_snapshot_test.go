package clustertest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// The tests in this file copy a partition of at least copyMiB between
// replicas, cut into 64 KiB chunks on the wire and 256 KiB batches in the
// file, so that every copy spans hundreds of each and a test can stop it
// part way.
const (
	copyMiB     = 40
	copyChunk   = 64 << 10
	copyBatch   = 256 << 10
	rowBytes    = 64 << 10
	rowsPerMiB  = (1 << 20) / rowBytes
	rowsAtATime = 8
	// throttle makes a 40 MiB transfer last about ten seconds, long
	// enough for a test to act at its midpoint.
	throttle = 4 << 20
)

// copyWait bounds a wait for a copy to be built, sent and installed, and
// the replica to converge. A 40 MiB copy under -race takes tens of seconds
// at most; minutes means it is not coming.
const copyWait = 3 * time.Minute

// rowVID is the vertex id of the i-th row a fill writes. The ids are spread
// across the low part of the keyspace so that splitting at rowVID(n/2)
// moves half of them.
func rowVID(i int) uint64 { return uint64(i+1) << 40 }

// fillPartition writes about mib MiB of incompressible vertex properties
// into partition pid through its leader, rowsAtATime rows to an entry. It
// returns how many rows it wrote.
func fillPartition(t *testing.T, c *Cluster, pid uint32, mib int) int {
	t.Helper()
	rows := mib * rowsPerMiB
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for i := 0; i < rows; i += rowsAtATime {
		vals := make([][]byte, 0, rowsAtATime)
		for j := i; j < min(i+rowsAtATime, rows); j++ {
			v := make([]byte, rowBytes)
			_, _ = rand.Read(v)
			vals = append(vals, v)
		}
		err := retryOnLeader(ctx, c, pid, func(x *kv.Txn) error {
			for k, v := range vals {
				vid := rowVID(i + k)
				if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
					return err
				}
				if err := x.Set(kv.VertexPropKey(pid, vid, 1), v); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("fill partition %d, rows %d..: %v", pid, i, err)
		}
	}
	return rows
}

// retryOnLeader runs a write on whichever node leads pid, trying again on
// the next leader while ctx lasts: a test that moves leadership must not
// fail on a write that met the move.
func retryOnLeader(ctx context.Context, c *Cluster, pid uint32, fn func(*kv.Txn) error) error {
	return testkit.Retry(ctx, nil, func() error {
		l := c.Leader(pid)
		if l == nil {
			return errors.New("no leader")
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return l.Write(wctx, pid, fn)
	})
}

// load writes small rows to pid at about perSec a second until stopped, and
// counts the writes that landed. Writes that fail (a leader moving, a node
// killed) are dropped, not retried: the load is there to keep the log
// moving, not to be checked.
type load struct {
	stop    chan struct{}
	done    sync.WaitGroup
	landed  atomic.Int64
	stopped sync.Once
}

// The load writes through the nodes running when it starts, never the
// harness: a test kills and restarts nodes while it runs, and the harness's
// node map is not safe to read meanwhile. A node killed under it fails its
// writes, which the load drops; the others carry on.
func startLoad(t *testing.T, c *Cluster, pid uint32, perSec int) *load {
	t.Helper()
	l := &load{stop: make(chan struct{})}
	nodes := c.Nodes()
	sem := make(chan struct{}, 32)
	l.done.Add(1)
	go func() {
		defer l.done.Done()
		tick := time.NewTicker(time.Second / time.Duration(perSec))
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-l.stop:
				return
			case <-tick.C:
			}
			var leader *cluster.Node
			for _, n := range nodes {
				if n.IsLeader(pid) {
					leader = n
				}
			}
			if leader == nil {
				continue
			}
			select {
			case sem <- struct{}{}:
			default:
				continue // the cluster is behind; skip a beat rather than pile up
			}
			l.done.Add(1)
			go func(i int) {
				defer l.done.Done()
				defer func() { <-sem }()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				key := kv.DataKey(pid, fmt.Appendf(nil, "load-%d", i), 1)
				if leader.Write(ctx, pid, func(x *kv.Txn) error { return x.Set(key, []byte("v")) }) == nil {
					l.landed.Add(1)
				}
			}(i)
		}
	}()
	t.Cleanup(l.Stop)
	return l
}

// Stop ends the load and waits for every write in flight.
func (l *load) Stop() {
	l.stopped.Do(func() { close(l.stop) })
	l.done.Wait()
}

// digest hashes a node's latest view of a partition, key by key, leaving
// out the two keys that move on every replica without any write: the
// applied state, which every close and GC round rewrites, and the GC safe
// point. A node that cannot read the partition yet is an error, not a
// failure.
func digest(n *cluster.Node, pid uint32) (string, int, error) {
	moving := map[string]bool{string(kv.AppliedIndexKey(pid)): true, string(kv.TxnGCSafePointKey(pid)): true}
	h := sha256.New()
	rows := 0
	err := n.Read(pid, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionPrefix(pid), func(k, v []byte) error {
			if moving[string(k)] {
				return nil
			}
			var l [8]byte
			binary.BigEndian.PutUint64(l[:], uint64(len(k)))
			h.Write(l[:])
			h.Write(k)
			binary.BigEndian.PutUint64(l[:], uint64(len(v)))
			h.Write(l[:])
			h.Write(v)
			rows++
			return nil
		})
	})
	return hex.EncodeToString(h.Sum(nil)), rows, err
}

// waitConverged waits until every listed node holds the same bytes for pid,
// row for row, and has applied at least what the leader had applied when
// the wait began.
func waitConverged(t *testing.T, c *Cluster, pid uint32, ids []uint64) {
	t.Helper()
	lead := c.LeaderID(pid)
	if lead == 0 {
		c.WaitForLeader(t, pid)
		lead = c.LeaderID(pid)
	}
	want := c.AppliedIndex(t, lead, pid)
	deadline := time.Now().Add(testkit.Scale(copyWait))
	var last string
	for {
		sums := map[string]bool{}
		ok := true
		var rows int
		for _, id := range ids {
			n := c.Node(id)
			if n == nil {
				ok, last = false, fmt.Sprintf("node %d is not running", id)
				break
			}
			if at, err := n.AppliedIndex(pid); err != nil || at < want {
				ok, last = false, fmt.Sprintf("node %d has applied %d of %d (%v)", id, at, want, err)
				break
			}
			sum, r, err := digest(n, pid)
			if err != nil {
				ok, last = false, fmt.Sprintf("node %d: %v", id, err)
				break
			}
			sums[sum], rows = true, r
		}
		if ok && len(sums) == 1 {
			t.Logf("partition %d: nodes %v converged on %d rows", pid, ids, rows)
			return
		}
		if ok {
			last = fmt.Sprintf("%d different digests", len(sums))
		}
		if time.Now().After(deadline) {
			t.Fatalf("partition %d: nodes %v did not converge within %v: %s", pid, ids, copyWait, last)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// addByCopy adds id to pid as PD's add sequence does, on a store already
// running the partition's group (WithSpareNode): a learner first, then,
// once a copy has filled it, a voter. Each step is skipped once done, so
// running one again on a new leader cannot apply it twice.
func addByCopy(t *testing.T, c *Cluster, pid uint32, id uint64, d time.Duration) {
	t.Helper()
	voter := func() bool {
		lead := c.Leader(pid)
		if lead == nil {
			return false
		}
		vs, err := lead.Voters(pid)
		return err == nil && slices.Contains(vs, id)
	}
	step := func(kind rpc.Operator_Kind, done func() bool) {
		t.Helper()
		if err := c.OnLeader(t, pid, func(lead *cluster.Node) error {
			if done() {
				return nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(20*time.Second))
			defer cancel()
			cv, err := lead.ConfVer(pid)
			if err != nil {
				return err
			}
			return lead.ApplyOperator(ctx, &rpc.Operator{Kind: kind, PartitionId: pid, Target: id, ConfVer: cv})
		}); err != nil {
			t.Fatalf("%v of node %d in partition %d: %v", kind, id, pid, err)
		}
	}
	step(rpc.Operator_ADD_LEARNER, func() bool { return c.Node(id).IsLearner(pid) || voter() })
	waitFor(t, d, fmt.Sprintf("learner %d of partition %d to install a copy", id, pid), func() bool {
		return c.CopyStats(id).Installed > 0
	})
	step(rpc.Operator_ADD_REPLICA, voter)
	waitFor(t, d, fmt.Sprintf("node %d to be a voter of partition %d", id, pid), voter)
}

// waitFor polls cond until it holds, failing the test after d, scaled.
func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	testkit.WaitFor(t, d, cond, "%s", what)
}

// follower returns a voter of pid other than its leader and skip.
func follower(t *testing.T, c *Cluster, pid uint32, skip uint64) uint64 {
	t.Helper()
	lead := c.LeaderID(pid)
	for _, n := range c.Nodes() {
		if id := n.ID(); id != lead && id != skip && n.Hosts(pid) && !n.IsLearner(pid) {
			if vs, err := n.Voters(pid); err == nil && slices.Contains(vs, id) {
				return id
			}
		}
	}
	t.Fatalf("partition %d has no follower but %d and %d", pid, lead, skip)
	return 0
}

// copies sums the copy counts of the listed nodes over every run of each
// (Cluster.CopyStats), so a restart between two reads loses nothing.
func copies(c *Cluster, ids ...uint64) cluster.CopyStats {
	var s cluster.CopyStats
	for _, id := range ids {
		s = addCopyStats(s, c.CopyStats(id))
	}
	return s
}

// countWait bounds how long a copy's count may trail the copy's effect: a
// node counts an install once its rows are visible, and a send once the
// receiver has the copy, so a test that has seen a replica converge can
// read the count a moment too early. Far longer than that moment, and far
// shorter than a copy: a copy never made is not counted in it either.
const countWait = 10 * time.Second

// counted reports whether cond, a check of copy counts, holds within
// countWait, scaled. A test asserts on it rather than reading a count once.
func counted(cond func() bool) bool {
	return testkit.Within(countWait, cond)
}

// behindTheLog kills a follower of partition 1, fills the partition with
// copyMiB while it is down, and waits for the leader's log to be truncated
// past where the follower stopped, so that it can only be caught up by a
// copy. It returns the follower.
func behindTheLog(t *testing.T, c *Cluster) uint64 {
	t.Helper()
	victim := follower(t, c, 1, 0)
	c.Kill(victim)
	// Past what the leader had applied when the follower stopped, with room
	// for entries the follower may have been sent but not yet applied.
	stoppedAt := c.AppliedIndex(t, c.LeaderID(1), 1) + 64
	fillPartition(t, c, 1, copyMiB)
	waitFor(t, time.Minute, "the leader's log to be truncated past the stopped follower", func() bool {
		lead := c.LeaderID(1)
		return lead != 0 && c.FirstIndex(t, lead, 1) > stoppedAt+1
	})
	lead := c.LeaderID(1)
	t.Logf("node %d stopped before %d; leader %d keeps its log from %d, applied %d", victim, stoppedAt,
		lead, c.FirstIndex(t, lead, 1), c.AppliedIndex(t, lead, 1))
	return victim
}

// halfCopied waits until node id has received at least half of a copy of
// a copyMiB partition, and returns that copy, named from its partial
// file's name (partition-index-term) in the same directory listing that
// showed it half way. Read again later, the partial may have become a
// staged copy meanwhile on a runner that stalled (CI: "receiving 0 copies").
func halfCopied(t *testing.T, c *Cluster, id uint64) cluster.InstalledCopy {
	t.Helper()
	dir := c.cfgs[id].SnapshotDir
	if dir == "" {
		dir = filepath.Join(c.cfgs[id].DataDir, "snapshots")
	}
	var (
		cp   cluster.InstalledCopy
		held int64
	)
	waitFor(t, copyWait, fmt.Sprintf("node %d to receive half a copy", id), func() bool {
		parts, err := filepath.Glob(filepath.Join(dir, "*.part"))
		if err != nil {
			t.Fatal(err)
		}
		if len(parts) != 1 {
			if len(parts) > 1 {
				t.Fatalf("node %d is receiving %d copies, want 1: %v", id, len(parts), parts)
			}
			if staged, _ := filepath.Glob(filepath.Join(dir, "*.staged")); len(staged) > 0 {
				t.Fatalf("node %d holds a whole copy %v: it landed before the test saw it half way", id, staged)
			}
			return false
		}
		st, err := os.Stat(parts[0])
		if err != nil || st.Size() < copyMiB<<20/2 {
			return false
		}
		name := strings.TrimSuffix(filepath.Base(parts[0]), ".part")
		if _, err := fmt.Sscanf(name, "%d-%d-%d", &cp.Partition, &cp.Index, &cp.Term); err != nil {
			t.Fatalf("copy file %s: %v", parts[0], err)
		}
		held = st.Size()
		return true
	})
	t.Logf("node %d holds %d bytes of copy %+v", id, held, cp)
	return cp
}

// A follower that missed a whole partition's worth of writes, behind
// everything the leader's log still holds, is caught up by one copy of the
// partition, and ends with the leader's bytes.
func TestAFollowerFarBehindCatchesUpByCopy(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch))
	victim := behindTheLog(t, c)
	c.Restart(t, victim)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	if !counted(func() bool { return c.CopyStats(victim).Installed > 0 }) {
		t.Error("the follower caught up without installing a copy; the test proves nothing")
	}
	if !counted(func() bool { return copies(c, 1, 2, 3).Sent > 0 }) {
		t.Errorf("no copy was sent: %+v", copies(c, 1, 2, 3))
	}
}

// PD moves a replica of a large partition onto a store that held none of
// it. The store is added as PD adds every replica -- a learner, caught up
// by a copy, then a voter -- and the move then vacates the source. The
// partition ends on the new set of voters, every one with the same bytes.
//
// The new store is a spare (WithSpareNode), not a store that hosts nothing
// (WithNonHostingNode): a node starts a partition's group only for a
// partition its own configuration lists, so a replica moved onto a store
// that hosts nothing is never started there. That is a gap in moving
// replicas, not in copies; see the Task 6 report.
func TestPDAddsAReplicaToALargePartition(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch), WithSpareNode())
	const spare = 4
	fillPartition(t, c, 1, copyMiB)
	source := follower(t, c, 1, 0)
	addByCopy(t, c, 1, spare, copyWait)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(copyWait))
	defer cancel()
	// The operator PD's scheduler issues to vacate a replica, on the
	// leader. Issued again, at the conf_ver then current, only when
	// leadership moved under it or raft dropped a proposal for want of a
	// leader, as PD would issue it again: the move skips a step already
	// done. Any other error is the move's.
	var leaderAt uint64
	err := testkit.Retry(ctx, func(err error) bool {
		return leaderAt == 0 || errors.Is(err, raft.ErrProposalDropped) || c.LeaderID(1) != leaderAt
	}, func() error {
		leaderAt = c.LeaderID(1)
		lead := c.Node(leaderAt)
		if lead == nil {
			return errors.New("no leader")
		}
		confVer, err := lead.ConfVer(1)
		if err != nil {
			return err
		}
		return lead.ApplyOperator(ctx, &rpc.Operator{
			Kind: rpc.Operator_MOVE_REPLICA, PartitionId: 1, Source: source, Target: spare, ConfVer: confVer,
		})
	})
	if err != nil {
		t.Fatalf("move partition 1 from %d to %d: %v", source, spare, err)
	}
	voters := []uint64{}
	for _, id := range []uint64{1, 2, 3, spare} {
		if id != source {
			voters = append(voters, id)
		}
	}
	waitConverged(t, c, 1, voters)
	got, err := c.Leader(1).Voters(1)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, voters) {
		t.Errorf("voters after the move = %v, want %v", got, voters)
	}
	if !counted(func() bool { return c.CopyStats(spare).Installed > 0 }) {
		t.Error("the new replica was caught up without a copy; the test proves nothing")
	}
}

// A copy sent while the partition takes a steady write load lands: the
// transfer is throttled to last about ten seconds, during which far more
// entries apply than the log keeps, and the log is held at the copy's
// index until it is installed, so the follower goes on from the log. One
// copy is built for it, not a stream of them.
//
// The hold is judged by the leader's log itself: sampled while the copy
// is in flight, it still started at or before the copy's index when the
// leader had applied well past what the log keeps beyond it. That is what
// a load outrunning the kept tail means, without asking the load for a
// rate a loaded -race runner may not give (CI: a floor of 256 entries).
//
// One copy: the follower installs exactly one. Exactly one built, too,
// unless leadership moved (a new leader builds its own) or the other
// follower, stalled past the 1s hold, needed one of its own: then the
// build count is about more than this follower, and is only logged.
func TestACopyLandsUnderASteadyWriteLoad(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch),
		WithSnapshotBytesPerSec(throttle))
	before := copies(c, 1, 2, 3)
	victim := behindTheLog(t, c)
	w := startLoad(t, c, 1, 200)

	lead := c.LeaderID(1)
	other := follower(t, c, 1, victim)
	otherBefore := c.CopyStats(other).Installed
	from := c.AppliedIndex(t, lead, 1)
	began := time.Now()
	c.Restart(t, victim)
	type logMark struct{ first, applied uint64 }
	var (
		marks []logMark
		moved bool
	)
	waitFor(t, copyWait, "the copy to be installed", func() bool {
		if l := c.LeaderID(1); l != lead {
			moved = moved || l != 0
		} else {
			marks = append(marks, logMark{c.FirstIndex(t, l, 1), c.AppliedIndex(t, l, 1)})
		}
		return c.Node(victim).CopyStats().Installed > 0
	})
	took := time.Since(began)
	applied := c.AppliedIndex(t, c.LeaderID(1), 1) - from
	t.Logf("the copy landed %v after the restart; %d entries applied meanwhile", took.Round(time.Millisecond), applied)
	if !counted(func() bool { return len(c.Node(victim).InstalledCopiesForTest()) > 0 }) {
		t.Fatal("the install was counted but not recorded")
	}
	cp := c.Node(victim).InstalledCopiesForTest()[0]
	// The kept tail is 8 entries in the harness's fast mode; four times
	// that past the copy is several truncation passes' worth.
	const past = 4 * 8
	held := false
	for _, m := range marks {
		if m.first <= cp.Index+1 && m.applied >= cp.Index+past {
			held = true
			break
		}
	}
	if !held && !moved {
		t.Errorf("the leader's log was never seen holding the copy at %d with %d entries applied past it; "+
			"the load did not outrun the kept tail, or the log was not held (samples %+v)",
			cp.Index, past, marks[max(0, len(marks)-5):])
	}
	waitFor(t, copyWait, "the follower to catch up under load", func() bool {
		at, err := c.Node(victim).AppliedIndex(1)
		return err == nil && at+50 >= c.AppliedIndex(t, c.LeaderID(1), 1)
	})
	w.Stop()
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	if w.landed.Load() == 0 {
		t.Error("no write of the load landed")
	}
	moved = moved || c.LeaderID(1) != lead
	if got := c.Node(victim).InstalledCopiesForTest(); len(got) != 1 && !moved {
		t.Errorf("the follower installed %d copies, want 1: %+v", len(got), got)
	}
	after := copies(c, 1, 2, 3)
	built := after.Built - before.Built
	switch otherInstalled := c.CopyStats(other).Installed - otherBefore; {
	case moved || otherInstalled > 0:
		t.Logf("%d copies built; leadership moved: %v, the other follower installed %d", built, moved, otherInstalled)
	case built != 1:
		t.Errorf("%d copies were built, want exactly 1", built)
	}
}

// The leader is killed while it sends a copy. The follower is caught up by
// the next leader's copy, and the old leader, back, converges too.
//
// So the test asserts recovery, not a resume: the new leader builds a copy
// of its own, at its own index and term, and the follower's partial file
// is of a different copy, swept rather than resumed. A resume is the
// receiver-killed test's to show, where the same sender comes back to the
// same copy.
func TestTheSenderIsKilledMidTransfer(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch),
		WithSnapshotBytesPerSec(throttle))
	victim := behindTheLog(t, c)
	c.Restart(t, victim)
	stale := halfCopied(t, c, victim)
	sender := c.LeaderID(1)
	others := []uint64{}
	for _, id := range []uint64{1, 2, 3} {
		if id != sender {
			others = append(others, id)
		}
	}
	// Summed over the survivors: whichever of them leads when the copy is
	// sent, and leadership may move again after it.
	sentBefore := copies(c, others...).Sent
	c.Kill(sender)
	waitFor(t, time.Minute, "a new leader", func() bool {
		id := c.LeaderID(1)
		return id != 0 && id != sender
	})
	waitConverged(t, c, 1, others)
	if !counted(func() bool { return c.CopyStats(victim).Installed > 0 }) {
		t.Error("the follower caught up without a copy")
	}
	if !counted(func() bool { return copies(c, others...).Sent > sentBefore }) {
		t.Error("no surviving node sent a copy")
	}
	// The killed sender's copy can never be finished; the new leader's
	// replaced it, and its partial must not hold the disk.
	if left := copyFiles(t, c, victim, stale); len(left) != 0 {
		t.Errorf("the killed sender's partial copy is still on disk: %v", left)
	}
	c.Restart(t, sender)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
}

// The follower is killed while it receives a copy. Back, it resumes the
// same copy from what it held, not from the first byte, and converges.
func TestTheReceiverIsKilledMidTransfer(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch),
		WithSnapshotBytesPerSec(throttle))
	victim := behindTheLog(t, c)
	c.Restart(t, victim)
	halfCopied(t, c, victim)
	sender := c.LeaderID(1)
	c.Kill(victim)
	c.Restart(t, victim)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	if !counted(func() bool { return c.CopyStats(sender).Resumed > 0 }) {
		t.Errorf("the second attempt started from the first byte: %+v", c.CopyStats(sender))
	}
	if !counted(func() bool { return c.CopyStats(victim).Installed > 0 }) {
		t.Error("the follower caught up without a copy")
	}
}

// errKilled stands for the process dying at the hooked install batch.
var errKilled = errors.New("killed by the test")

// The follower is killed while it installs a copy, half its batches in.
// Back, it redoes the install from the staged file it kept, and is caught
// up from the log after it: the leader neither builds nor sends again.
func TestTheReceiverIsKilledMidInstall(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch))
	victim := behindTheLog(t, c)
	// A 40 MiB copy in 256 KiB batches has about 210 of them (214 measured).
	const killAt = 80
	reached := make(chan struct{})
	var once sync.Once
	c.Configure(victim, func(cfg *cluster.Config) {
		cfg.InstallBatchHook = func(_ uint32, batch int) error {
			if batch < killAt {
				return nil
			}
			once.Do(func() { close(reached) })
			return errKilled
		}
	})
	c.Restart(t, victim)
	select {
	case <-reached:
	case <-time.After(copyWait):
		t.Fatalf("the install never reached batch %d", killAt)
	}
	lead := c.LeaderID(1)
	c.Kill(victim)
	// The copy was delivered before its install began; its send is counted
	// a moment later, and must be by the time it is compared.
	if !counted(func() bool { return copies(c, 1, 2, 3).Sent > 0 }) {
		t.Fatal("the copy being installed was never counted as sent")
	}
	sent := copies(c, 1, 2, 3)
	c.Configure(victim, func(cfg *cluster.Config) { cfg.InstallBatchHook = nil })
	c.Restart(t, victim)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	if !counted(func() bool { return c.CopyStats(victim).Installed > 0 }) {
		t.Error("the restarted follower did not install the staged copy")
	}
	after := copies(c, 1, 2, 3)
	// A new leader has no copy and must build one for whoever it finds
	// behind: the claim is about the leader that sent this copy.
	if now := c.LeaderID(1); now != lead {
		t.Logf("leadership moved from %d to %d while the follower was down; copies %+v before, %+v after",
			lead, now, sent, after)
	} else if after.Built != sent.Built || after.Sent != sent.Sent {
		t.Errorf("the leader built or sent again after the restart: %+v before, %+v after", sent, after)
	}
}

// Leadership moves while the leader sends a copy (Review Focus 1).
//
// The scenario is forced, not hoped for: the old leader's copy is half
// received when leadership moves, and the old leader's transfer, throttled
// but alive, is waited for until it has delivered the whole copy. By then
// the follower has heard the new leader's term, so the old copy is from a
// superseded term and must not be installed; the new leader, which has
// the follower behind its log too, builds and sends its own. One install,
// of the new leader's copy, is the correct outcome. Every install the
// follower makes is in (term, index) order, and the last is above the old
// copy.
func TestALeaderChangeDuringATransfer(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch),
		WithSnapshotBytesPerSec(throttle))
	victim := behindTheLog(t, c)
	// While hold is set the follower refuses every copy but the old
	// leader's, so the new leader's copy cannot replace it before it is
	// delivered: the late delivery happens on every run, not when the race
	// goes that way. The new leader retries once hold is cleared.
	var hold atomic.Bool
	var staleID atomic.Value
	staleID.Store("")
	c.Configure(victim, func(cfg *cluster.Config) {
		cfg.ReceiveCopyHook = func(_ uint32, id string) error {
			if hold.Load() && id != staleID.Load().(string) {
				return fmt.Errorf("copy %s held back by the test until the old leader's has landed", id)
			}
			return nil
		}
	})
	c.Restart(t, victim)
	stale := halfCopied(t, c, victim)
	staleID.Store(fmt.Sprintf("%d-%d-%d", stale.Partition, stale.Index, stale.Term))
	hold.Store(true)
	old := c.Leader(1)
	oldID := c.LeaderID(1)
	sentBefore := old.CopyStats().Sent
	target := follower(t, c, 1, victim)
	confVer, err := old.ConfVer(1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := old.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_TRANSFER_LEADER, PartitionId: 1, Target: target, ConfVer: confVer,
	}); err != nil {
		t.Fatalf("transfer leadership to %d: %v", target, err)
	}
	waitFor(t, time.Minute, "leadership to move", func() bool { return c.LeaderID(1) == target })
	waitFor(t, copyWait, fmt.Sprintf("node %d, no longer leading, to finish sending its copy", oldID), func() bool {
		return c.Node(oldID).CopyStats().Sent > sentBefore
	})
	hold.Store(false)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	counted(func() bool { return len(c.Node(victim).InstalledCopiesForTest()) > 0 })
	installs := c.Node(victim).InstalledCopiesForTest()
	t.Logf("the old leader's copy: %+v; installs: %+v", stale, installs)
	if len(installs) == 0 {
		t.Fatal("the follower caught up without a copy")
	}
	for i, in := range installs {
		if in.Index == stale.Index && in.Term == stale.Term {
			t.Errorf("install %d is the old leader's copy %+v, delivered after its term was superseded", i, in)
		}
		if i > 0 && !copyAfter(in, installs[i-1]) {
			t.Errorf("install %d (%+v) is not after install %d (%+v): installs went backwards",
				i, in, i-1, installs[i-1])
		}
	}
	if last := installs[len(installs)-1]; !copyAfter(last, stale) {
		t.Errorf("the last install %+v is not after the old leader's copy %+v", last, stale)
	}
	if left := copyFiles(t, c, victim, stale); len(left) != 0 {
		t.Errorf("the old leader's superseded copy is still on disk: %v", left)
	}
}

// copyFiles lists what node id holds of a copy as a receiver: its partial
// and staged files.
func copyFiles(t *testing.T, c *Cluster, id uint64, cp cluster.InstalledCopy) []string {
	t.Helper()
	dir := c.cfgs[id].SnapshotDir
	if dir == "" {
		dir = filepath.Join(c.cfgs[id].DataDir, "snapshots")
	}
	var out []string
	for _, ext := range []string{".part", ".staged"} {
		m, err := filepath.Glob(filepath.Join(dir, fmt.Sprintf("%d-%d-%d.*%s", cp.Partition, cp.Index, cp.Term, ext)))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, m...)
	}
	return out
}

// copyAfter reports whether copy a is strictly after copy b in (term,
// index) order: a later term, or the same term and a higher index.
func copyAfter(a, b cluster.InstalledCopy) bool {
	return a.Term > b.Term || a.Term == b.Term && a.Index > b.Index
}

// The partition splits while a copy of it is sent (Review Focus 4). The
// copy was read before the split; the follower installs it and replays the
// split from the log, so every replica ends with the same two ranges and
// the same rows in each.
func TestASplitDuringACopy(t *testing.T) {
	// Unmanaged: a managed store with two partitions needs PD for its
	// timestamps, and this test is about the copy, not the clock.
	c := Start(t, 3, 1, WithSnapshotSizes(copyChunk, copyBatch), WithSnapshotBytesPerSec(throttle))
	victim := behindTheLog(t, c)
	c.Restart(t, victim)
	halfCopied(t, c, victim)
	at := rowVID(copyMiB * rowsPerMiB / 2)
	ctx, cancel := context.WithTimeout(context.Background(), copyWait)
	defer cancel()
	if err := retrySplit(ctx, c, 1, 2, at); err != nil {
		t.Fatalf("split partition 1 at %d: %v", at, err)
	}
	waitFor(t, copyWait, "every replica to host the split's child", func() bool {
		for _, id := range []uint64{1, 2, 3} {
			n := c.Node(id)
			if n == nil {
				return false
			}
			if r, err := n.Range(2); err != nil || r.Lo != at {
				return false
			}
		}
		return true
	})
	for _, pid := range []uint32{1, 2} {
		waitConverged(t, c, pid, []uint64{1, 2, 3})
		var want kv.VIDRange
		for i, id := range []uint64{1, 2, 3} {
			r, err := c.Node(id).Range(pid)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				want = r
			} else if r != want {
				t.Errorf("node %d has partition %d at %v, node 1 at %v", id, pid, r, want)
			}
		}
	}
	if !counted(func() bool { return c.CopyStats(victim).Installed > 0 }) {
		t.Error("the follower caught up without a copy")
	}
}

// retrySplit splits pid on its leader, trying again while ctx lasts if
// leadership is moving.
func retrySplit(ctx context.Context, c *Cluster, pid, newPID uint32, at uint64) error {
	return testkit.Retry(ctx, nil, func() error {
		l := c.Leader(pid)
		if l == nil {
			return errors.New("no leader")
		}
		return l.Split(ctx, pid, newPID, at)
	})
}

// A follower killed under load just after a truncation pass, and whose
// data store comes back without the writes it had not synced, recovers
// from the log, without a copy. The truncation pass syncs the data store
// before it truncates, so the store can lose no more than what came after
// the log's first index, and the log still holds that.
//
// The loss is simulated: the harness's Kill closes the stores, which
// flushes everything, so the test rewrites the follower's data store as it
// would be after losing every write the truncation had not covered. That
// is the worst case the sync promises to survive, at the log's first
// index: the store is put back to the first applied state at or past it.
func TestARestartAfterLosingUnsyncedWritesRecoversFromTheLog(t *testing.T) {
	// The production log policy, keeping 1024 entries and holding a
	// silent follower five minutes, so a copy is not the easy way out;
	// truncation passes every 50 ms, so one has just run.
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch),
		WithProductionSnapshots(), WithGCInterval(50*time.Millisecond))
	fillPartition(t, c, 1, copyMiB)
	w := startLoad(t, c, 1, 200)
	victim := follower(t, c, 1, 0)
	// First a log long enough that truncation drops entries, then the
	// moment just after a pass: the follower's first index moves.
	waitFor(t, 2*time.Minute, "the follower's log to be truncated", func() bool {
		return c.FirstIndex(t, victim, 1) > 256
	})
	first := c.FirstIndex(t, victim, 1)
	waitFor(t, time.Minute, "a truncation pass on the follower", func() bool {
		return c.FirstIndex(t, victim, 1) > first
	})
	before := copies(c, 1, 2, 3)
	// A lower bound on what the store held at the kill: the load goes on
	// applying until the close.
	atKill := c.AppliedIndex(t, victim, 1)
	c.Kill(victim)

	raftDir, dataDir := c.cfgs[victim].RaftDir, c.cfgs[victim].DataDir
	first = raftFirstIndex(t, raftDir, 1)
	kept := loseUnsyncedWrites(t, dataDir, 1, first-1)
	t.Logf("the follower's log starts at %d; its data store went from at least %d to %d", first, atKill, kept)
	if kept >= atKill {
		t.Fatalf("the data store kept %d, not below the %d it had applied at the kill: no write was lost, and the test proves nothing", kept, atKill)
	}

	c.Restart(t, victim)
	waitFor(t, copyWait, "the follower to catch up under load", func() bool {
		at, err := c.Node(victim).AppliedIndex(1)
		return err == nil && at+50 >= c.AppliedIndex(t, c.LeaderID(1), 1)
	})
	w.Stop()
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	after := copies(c, 1, 2, 3)
	if after.Built != before.Built || after.Sent != before.Sent {
		t.Errorf("a copy was built or sent: %+v before the kill, %+v after", before, after)
	}
	if got := c.Node(victim).CopyStats().Installed; got != 0 {
		t.Errorf("the follower installed %d copies; it should have needed only the log", got)
	}
}

// raftFirstIndex reads a stopped node's first retained log index.
func raftFirstIndex(t *testing.T, dir string, group uint64) uint64 {
	t.Helper()
	db, err := raftdb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	st, err := db.Storage(group)
	if err != nil {
		t.Fatal(err)
	}
	first, err := st.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	return first
}

// loseUnsyncedWrites rewrites a stopped node's managed data store as it
// would be had it lost every write after the first applied state at or past
// index floor: every version of partition pid newer than that state's own
// is dropped, and everything else is kept. It returns the applied index the
// store is left at.
//
// Badger cannot delete one version of a key, so the store is rebuilt: every
// version kept is copied into a new store at its own version, and the new
// store replaces the old.
func loseUnsyncedWrites(t *testing.T, dir string, pid uint32, floor uint64) uint64 {
	t.Helper()
	src, err := kv.Open(kv.Options{Dir: dir, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	// The applied state is written by every entry that applies, at the
	// entry's store timestamp: the first one at or past floor is where the
	// store is put back to, and its version is the cut.
	appliedKey := kv.AppliedIndexKey(pid)
	var cut, kept uint64
	if err := src.ScanVersions(appliedKey, func(op kv.Op) error {
		if string(op.Key) != string(appliedKey) || op.Delete || len(op.Val) < 8 {
			return nil
		}
		idx := binary.BigEndian.Uint64(op.Val)
		if idx >= floor && (cut == 0 || op.Version < cut) {
			cut, kept = op.Version, idx
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if cut == 0 {
		t.Fatalf("no applied state at or past %d to put the store back to", floor)
	}
	prefix := kv.PartitionPrefix(pid)
	var ops []kv.Op
	if err := src.ScanVersions(nil, func(op kv.Op) error {
		if len(op.Key) >= len(prefix) && string(op.Key[:len(prefix)]) == string(prefix) && op.Version > cut {
			return nil
		}
		op.Key = slices.Clone(op.Key)
		op.Val = slices.Clone(op.Val)
		ops = append(ops, op)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}

	rebuilt := dir + ".rebuilt"
	dst, err := kv.Open(kv.Options{Dir: rebuilt, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	for len(ops) > 0 {
		n := min(len(ops), 64)
		if err := dst.ApplyVersionedOps(ops[:n]); err != nil {
			t.Fatal(err)
		}
		ops = ops[n:]
	}
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	if err := kv.MarkMode(rebuilt, true); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(rebuilt, dir); err != nil {
		t.Fatal(err)
	}
	return kept
}

// A data directory written by the release before copies were files starts
// on this build: its raftdb holds a snapshot record in the old format, a
// whole dump of the partition, and its data store is empty, as one
// restored without its data directory, or lost to a disk, would be. The
// dump is installed once, the
// record is rewritten to carry no data, and the replica converges and goes
// on taking writes.
//
// The old-format record is written here, through raftdb, the way the old
// release wrote it (CreateSnapshot, then Compact), rather than read from a
// committed fixture: the format is a raft snapshot whose data is one
// WriteBatch of every version of every row of the partition.
func TestADataDirectoryFromTheLastReleaseStarts(t *testing.T) {
	// The old release sent a dump as one message capped at 32 MiB, so no
	// partition it snapshotted was larger: this one is as large as that
	// allowed, not the 40 MiB of the other tests in this file.
	const oldCap = 32 << 20
	c := Start(t, 3, 1, WithManagedStore(), WithProductionSnapshots())
	fillPartition(t, c, 1, 28)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	victim := follower(t, c, 1, 0)
	at := c.AppliedIndex(t, victim, 1)
	c.Kill(victim)

	cfg := c.cfgs[victim]
	dump := legacyDump(t, cfg.DataDir, 1)
	if len(dump) > oldCap {
		t.Fatalf("the dump is %d bytes, more than the old release could have written", len(dump))
	}
	writeLegacyRecord(t, cfg.RaftDir, 1, at, dump)
	// The last release kept no store identity; this one's, left in the
	// raft directory, would have the node refuse the empty data directory.
	forgetRaftIdentity(t, cfg.RaftDir)
	// The data store is gone: everything the partition holds on this node
	// must come out of the old-format record, and nothing else could
	// supply it, since the log is cut at the record.
	if err := os.RemoveAll(cfg.DataDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Logf("old-format record at %d, %d bytes; the data store is empty", at, len(dump))

	c.Restart(t, victim)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	_, idx, size, err := c.Node(victim).RaftLogForTest(1)
	if err != nil {
		t.Fatal(err)
	}
	if idx != at || size != 0 {
		t.Errorf("raftdb's snapshot record after the upgrade: index %d with %d bytes; want %d with none", idx, size, at)
	}
	if st := c.Node(victim).CopyStats(); st.Installed != 0 {
		t.Errorf("%d copies installed: the record, not a copy from the leader, should have caught the node up", st.Installed)
	}
	fillPartition(t, c, 1, 1)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
}

// legacyDump reads every version of every row of partition pid from a
// stopped node's managed data store into one WriteBatch, as the old
// release's snapshot did.
func legacyDump(t *testing.T, dir string, pid uint32) []byte {
	t.Helper()
	st, err := kv.Open(kv.Options{Dir: dir, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	wb := &rpc.WriteBatch{Pid: pid}
	if err := st.ScanVersions(kv.PartitionPrefix(pid), func(op kv.Op) error {
		wb.Ops = append(wb.Ops, &rpc.Op{Key: slices.Clone(op.Key), Val: slices.Clone(op.Val), Del: op.Delete, Version: op.Version})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b, err := proto.Marshal(wb)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// writeLegacyRecord records a whole dump as group's raftdb snapshot at
// index and truncates the log to it, as the old release's periodic
// snapshot did.
// forgetRaftIdentity removes the store identity from a stopped node's raft
// store, as a raft store written before identities existed has none.
func forgetRaftIdentity(t *testing.T, dir string) {
	t.Helper()
	db, err := badger.Open(badger.DefaultOptions(dir).WithLogger(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(txn *badger.Txn) error { return txn.Delete(raftdb.IdentityKey()) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeLegacyRecord(t *testing.T, dir string, group, index uint64, dump []byte) {
	t.Helper()
	db, err := raftdb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	st, err := db.Storage(group)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateSnapshot(index, nil, dump); err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(index); err != nil {
		t.Fatal(err)
	}
}
