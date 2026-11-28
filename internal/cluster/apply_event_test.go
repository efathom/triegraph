package cluster

import (
	"context"
	"sync"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// recorder collects every event a node reports.
type recorder struct {
	mu  sync.Mutex
	evs []ApplyEvent
}

func recordEvents(n *Node) *recorder {
	r := &recorder{}
	n.OnApply(func(e ApplyEvent) {
		r.mu.Lock()
		r.evs = append(r.evs, e)
		r.mu.Unlock()
	})
	return r
}

func (r *recorder) all() []ApplyEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]ApplyEvent(nil), r.evs...)
}

// topologyOf returns pid's topology events.
func (r *recorder) topologyOf(pid uint32) []ApplyEvent {
	var out []ApplyEvent
	for _, e := range r.all() {
		if e.PID == pid && e.Topology != nil {
			out = append(out, e)
		}
	}
	return out
}

// assertNoMovedRows fails if any event after the seeding carries moved rows: the
// only ops events here come from the seed writes, which precede the count.
func assertNoMovedRows(t *testing.T, r *recorder, from int) {
	t.Helper()
	for _, e := range r.all()[from:] {
		if len(e.Ops) != 0 {
			t.Errorf("event on partition %d at %d carries %d ops; a split or merge reports topology only",
				e.PID, e.TS, len(e.Ops))
		}
	}
}

func TestASplitReportsTopologyNotRows(t *testing.T) {
	n := openManagedNode(t)
	// 49's edge points at 50, across the cut; 60, 70 and 80 move with
	// their adjacency rows.
	seedVertices(t, n, 1, 10, 49, 60, 70, 80)
	r := recordEvents(n)
	before := len(r.all())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}

	parent := r.topologyOf(1)
	if len(parent) != 1 {
		t.Fatalf("parent topology events = %+v, want exactly one", parent)
	}
	if got := *parent[0].Topology; got != (Topology{Kind: TopologySplit, Other: 2, At: 50}) {
		t.Errorf("parent topology = %+v", got)
	}
	if parent[0].Ops != nil {
		t.Errorf("parent split event carries ops %v", parent[0].Ops)
	}
	splitTS := parent[0].TS
	if splitTS == 0 || parent[0].NewestTS != splitTS {
		t.Errorf("parent split event TS=%d NewestTS=%d, want both the split ts", splitTS, parent[0].NewestTS)
	}
	child := r.topologyOf(2)
	if len(child) != 1 {
		t.Fatalf("child topology events = %+v, want exactly one", child)
	}
	if got := child[0].Topology; got.Kind != TopologyBorn || got.Other != 1 || got.At != 50 {
		t.Errorf("child topology = %+v", got)
	}
	if child[0].TS != splitTS || child[0].NewestTS != splitTS {
		t.Errorf("child born event TS=%d NewestTS=%d, want both %d", child[0].TS, child[0].NewestTS, splitTS)
	}
	assertNoMovedRows(t, r, before)
}

func TestAMergeReportsTopologyNotRows(t *testing.T) {
	n := openManagedNode(t)
	seedVertices(t, n, 1, 10, 20, 60, 70)
	sctx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer scancel()
	if err := n.Split(sctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
	donorL, err := n.NewestAppliedTS(2)
	if err != nil {
		t.Fatal(err)
	}
	r := recordEvents(n)
	before := len(r.all())

	// Applied directly: a managed two-partition node would need PD to stamp
	// a proposed merge, and the apply path is what emits the events.
	l1, err := n.NewestAppliedTS(1)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := n.AppliedIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.applyMerge(1, idx+1, &rpc.MergeCommand{FromPid: 2, StoreTs: l1 + 1000}); err != nil {
		t.Fatal(err)
	}

	acc := r.topologyOf(1)
	if len(acc) != 1 || acc[0].Topology.Kind != TopologyMergedFrom || acc[0].Topology.Other != 2 {
		t.Fatalf("acceptor topology events = %+v, want one MergedFrom(2)", acc)
	}
	donor := r.topologyOf(2)
	if len(donor) != 1 || donor[0].Topology.Kind != TopologyMergedInto || donor[0].Topology.Other != 1 {
		t.Fatalf("donor topology events = %+v, want one MergedInto(1)", donor)
	}
	// L after the batch: the acceptor's moved to the merge's timestamp; the
	// donor applied nothing of its own, so its L is where it was.
	if acc[0].NewestTS != acc[0].TS || acc[0].TS == 0 {
		t.Errorf("acceptor MergedFrom TS=%d NewestTS=%d, want both the merge ts", acc[0].TS, acc[0].NewestTS)
	}
	if donor[0].NewestTS != donorL {
		t.Errorf("donor MergedInto NewestTS=%d, want its own L %d", donor[0].NewestTS, donorL)
	}
	assertNoMovedRows(t, r, before)
}

func TestEveryEventCarriesTheNewestTimestamp(t *testing.T) {
	n := openManagedNode(t)
	r := recordEvents(n)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	if err := n.applyClose(1, 2, &rpc.CloseCommand{StoreTs: 200}); err != nil {
		t.Fatal(err)
	}
	evs := r.all()
	if len(evs) != 2 {
		t.Fatalf("%d events, want 2", len(evs))
	}
	for i, want := range []uint64{100, 200} {
		if evs[i].TS != want || evs[i].NewestTS != want {
			t.Errorf("event %d: TS=%d NewestTS=%d, want both %d", i, evs[i].TS, evs[i].NewestTS, want)
		}
	}
	if evs[1].Ops != nil {
		t.Errorf("close event carries ops %v", evs[1].Ops)
	}
}

func TestAnUnmanagedEventsNewestTimestampIsZero(t *testing.T) {
	n := openUnmanagedNode(t)
	r := recordEvents(n)
	seedVertices(t, n, 1, 10)
	evs := r.all()
	if len(evs) == 0 {
		t.Fatal("no events")
	}
	for _, e := range evs {
		if e.NewestTS != 0 {
			t.Errorf("unmanaged event NewestTS = %d, want 0", e.NewestTS)
		}
	}
}
