package cluster

import (
	"testing"

	"triegraph/internal/snapfile"
)

// reportedCopy is the copy progress n's heartbeat reports for pid.
func reportedCopy(n *Node, pid uint32) uint64 {
	for _, pp := range n.heartbeatRequest().GetPartitions() {
		if pp.GetId() == pid {
			return pp.GetCopyProgress()
		}
	}
	return 0
}

// The bytes of a copy a placeholder receives are reported to PD as they
// arrive: its add is making progress, which nothing else shows while the
// learner's match index stands still.
func TestTheHeartbeatReportsACopyArriving(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.createReplica(createOp(2, 5, 200, 300)); err != nil {
		t.Fatal(err)
	}
	if got := reportedCopy(n, 2); got != 0 {
		t.Fatalf("copy progress %d before any copy, want 0", got)
	}
	chunk := []byte("some bytes of a copy")
	d := snapfile.Descriptor{Partition: 2, Index: 10, Term: 2, Size: uint64(2 * len(chunk)), Managed: n.data.Managed()}
	st, err := nodeSnapshotFiles{n}.Stage(2, d)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.WriteAt(0, chunk, snapfile.ChunkCRC(chunk)); err != nil {
		t.Fatal(err)
	}
	first := reportedCopy(n, 2)
	if first != uint64(len(chunk)) {
		t.Fatalf("copy progress %d after one chunk, want %d", first, len(chunk))
	}
	if err := st.WriteAt(int64(len(chunk)), chunk, snapfile.ChunkCRC(chunk)); err != nil {
		t.Fatal(err)
	}
	if got := reportedCopy(n, 2); got <= first {
		t.Fatalf("copy progress %d after a second chunk, want past %d", got, first)
	}
}
