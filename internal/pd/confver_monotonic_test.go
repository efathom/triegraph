package pd

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// conf_ver is an epoch: a leader's report below what PD holds -- a store
// still counting from 0, say -- must not lower it, and a report of 0 is
// no report at all.
func TestPDNeverLowersAConfVer(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct{ report, want uint64 }{
		{5, 5}, {3, 5}, {0, 5}, {6, 6},
	} {
		if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store:      &rpc.StorePb{Id: 1, Addr: "s1"},
			Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}, Leader: 1, ConfVer: step.report}},
		}); err != nil {
			t.Fatal(err)
		}
		if got := n.State().Directory().Partitions[1].ConfVer; got != step.want {
			t.Errorf("after a leader reported %d, conf_ver = %d, want %d", step.report, got, step.want)
		}
	}

	// The same rule where the directory is written.
	st := NewState()
	st.putPartitionLocked(&rpc.PartitionMetaPb{Id: 1, Voters: []uint64{1}, ConfVer: 7})
	st.putPartitionLocked(&rpc.PartitionMetaPb{Id: 1, Voters: []uint64{1}, ConfVer: 4})
	if got := st.dir.Partitions[1].ConfVer; got != 7 {
		t.Errorf("a put at conf_ver 4 over 7 left %d, want 7", got)
	}
}
