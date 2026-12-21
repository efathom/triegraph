package cluster

import (
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// backdate makes pid's placeholder look made ago.
func backdate(n *Node, pid uint32, ago time.Duration) {
	n.mu.Lock()
	n.placeholderSince[pid] = time.Now().Add(-ago)
	n.mu.Unlock()
}

// A placeholder of a partition PD's directory no longer has -- merged
// away, and ids are never reused -- is dropped: it never held data, and
// left, its range would refuse every order for the partition that
// absorbed it.
func TestAPlaceholderOfAPartitionPDNoLongerHasIsDropped(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.createReplica(createOp(2, 5, 200, 300)); err != nil {
		t.Fatal(err)
	}
	c := startTestPD(t)
	pdShows(t, c, &rpc.PartitionMetaPb{Id: 9, Voters: []uint64{2, 3}, Leader: 2, ConfVer: 3})
	checkRemovalsOften(t, n, c)
	wantNoRecord(t, n, 2)
	wantRecord(t, n, 1, ReplicaNormal)
}

// A placeholder that has not become a learner within AddTimeout and a
// margin of its creation, with PD's directory showing it no member, is
// dropped at the same conf_ver it was ordered at: PD's add abandoned it
// before its learner landed, or a new PD leader found the partition
// healthy. Younger, or a learner in PD's directory, it is kept.
func TestAStalePlaceholderIsDropped(t *testing.T) {
	for _, tc := range []struct {
		name    string
		learner bool
		age     time.Duration
		drop    bool
	}{
		{"young", false, time.Minute, false},
		{"stale", false, 21 * time.Minute, true},
		{"stale but a learner", true, time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, _ := placeholderNode(t)
			if err := n.createReplica(createOp(2, 5, 200, 300)); err != nil {
				t.Fatal(err)
			}
			p := &rpc.PartitionMetaPb{Id: 2, Voters: []uint64{2, 3}, Leader: 2, ConfVer: 5}
			if tc.learner {
				p.Learners, p.ConfVer = []uint64{1}, 6
			}
			c := startTestPD(t)
			pdShows(t, c, p)
			backdate(n, 2, tc.age)
			checkRemovalsOften(t, n, c)
			if tc.drop {
				wantNoRecord(t, n, 2)
			} else {
				wantRecord(t, n, 2, ReplicaPlaceholder)
			}
		})
	}
}
