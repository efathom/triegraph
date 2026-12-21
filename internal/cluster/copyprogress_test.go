package cluster

import (
	"testing"

	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// reportedCopy is the copy mark n's heartbeat reports for pid.
func reportedCopy(n *Node, pid uint32) *rpc.PartitionMetaPb {
	for _, pp := range n.heartbeatRequest().GetPartitions() {
		if pp.GetId() == pid {
			return pp
		}
	}
	return &rpc.PartitionMetaPb{}
}

// The furthest byte of a copy a placeholder has received is reported to
// PD, with the copy it is of: its add is making progress, which nothing
// else shows while the learner's match index stands still. A copy started
// again from its first byte does not raise it: only getting further does.
func TestTheHeartbeatReportsHowFarACopyGot(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.createReplica(createOp(2, 5, 200, 300)); err != nil {
		t.Fatal(err)
	}
	if got := reportedCopy(n, 2).GetCopyProgress(); got != 0 {
		t.Fatalf("copy progress %d before any copy, want 0", got)
	}
	chunk := []byte("some bytes of a copy")
	l := uint64(len(chunk))
	d := snapfile.Descriptor{Partition: 2, Index: 10, Term: 2, Size: 3 * l, Managed: n.data.Managed()}
	stage := func() rpc.SnapshotStage {
		t.Helper()
		st, err := nodeSnapshotFiles{n}.Stage(2, d)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	write := func(st rpc.SnapshotStage, off uint64) {
		t.Helper()
		if err := st.WriteAt(int64(off), chunk, snapfile.ChunkCRC(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	want := func(furthest uint64) {
		t.Helper()
		pp := reportedCopy(n, 2)
		if pp.GetCopyProgress() != furthest || pp.GetCopyIndex() != 10 || pp.GetCopyTerm() != 2 {
			t.Fatalf("copy mark = %d of copy (%d, %d), want %d of (10, 2)",
				pp.GetCopyProgress(), pp.GetCopyIndex(), pp.GetCopyTerm(), furthest)
		}
	}
	st := stage()
	write(st, 0)
	want(l)
	write(st, l)
	want(2 * l)
	// Given up on and started again from the first byte: bytes move, the
	// mark does not.
	st.Discard()
	st = stage()
	defer st.Close()
	write(st, 0)
	want(2 * l)
	write(st, l)
	want(2 * l)
	write(st, 2*l)
	want(3 * l)
}
