package clustertest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
)

// mergedCluster is four nodes on a managed store: partition 1 on node 1
// alone, partition 2 on nodes 2-4 (three voters, so it survives losing one).
// A trainer attaches to node 1, which hosts only partition 1. Closes run
// every 100 ms so the watermark moves without writes.
func mergedCluster(t *testing.T) *SamplingCluster {
	t.Helper()
	c := StartWithSampling(t, 4, 2, WithManagedStore(), WithRanges(twoPartitionRanges),
		WithPlacement(map[uint32][]uint64{1: {1}, 2: {2, 3, 4}}), WithCloseInterval(100*time.Millisecond))
	if !c.Serving(1).Hosts(1) || c.Serving(1).Hosts(2) {
		t.Fatalf("placement: node 1 hosts 1=%v 2=%v, want only partition 1", c.Serving(1).Hosts(1), c.Serving(1).Hosts(2))
	}
	c.reportAll(t)
	return c
}

// reportAll heartbeats every live node to PD, so the directory knows the
// current leaders and partitions now.
func (sc *SamplingCluster) reportAll(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, n := range sc.Nodes() {
		if err := n.ReportToPD(ctx, sc.PD.Client()); err != nil {
			t.Fatal(err)
		}
	}
}

// awaitDirectory heartbeats until PD's directory lists exactly pids: PD
// adopts a split or merge from the reports, which can take more than one
// round (the daemon's heartbeat loop does this every few seconds).
func (sc *SamplingCluster) awaitDirectory(t *testing.T, pids ...uint32) {
	t.Helper()
	Eventually(t, fmt.Sprintf("PD's directory to list partitions %v", pids), func() bool {
		sc.reportAll(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sc.PD.Client().InvalidateDirectory()
		d, err := sc.PD.Client().Directory(ctx)
		if err != nil || len(d.Partitions) != len(pids) {
			return false
		}
		for _, pid := range pids {
			if _, ok := d.Partitions[pid]; !ok {
				return false
			}
		}
		return true
	})
}

// writeEdge writes src -> src+1 into pid through its leader, retrying
// across elections.
func (sc *SamplingCluster) writeEdge(t *testing.T, pid uint32, src uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var err error
	for ctx.Err() == nil {
		l := sc.Leader(pid)
		if l == nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if err = l.Write(ctx, pid, func(x *kv.Txn) error {
			if err := x.CreateVertex(pid, src, []uint16{7}); err != nil {
				return err
			}
			return x.SetEdgeOut(pid, src, 3, src+1, 0, nil)
		}); err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("write %d into partition %d: %v", src, pid, err)
}

// mergedStream is a merged subscription through one node, drained in the
// background.
type mergedStream struct {
	ch  chan *rpc.GraphDelta
	err chan error
}

func (sc *SamplingCluster) subscribeMerged(t *testing.T, ctx context.Context, node uint64, since uint64) *mergedStream {
	t.Helper()
	conn, err := grpc.NewClient(sc.Addr(node), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stream, err := rpc.NewSamplingClient(conn).SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: since})
	if err != nil {
		t.Fatal(err)
	}
	ms := &mergedStream{ch: make(chan *rpc.GraphDelta, 4096), err: make(chan error, 1)}
	go func() {
		for {
			d, err := stream.Recv()
			if err != nil {
				ms.err <- err
				return
			}
			ms.ch <- d
		}
	}()
	return ms
}

// mergedLog is what a merged stream delivered, checked as it arrives.
type mergedLog struct {
	edges     map[uint64]int // src -> times inserted
	partOf    map[uint64]uint32
	resyncs   []*rpc.GraphDelta
	topology  []*rpc.GraphDelta
	watermark uint64
}

// until reads until the watermark reaches ts, checking it never regresses.
func (ms *mergedStream) until(t *testing.T, l *mergedLog, ts uint64, timeout time.Duration) {
	t.Helper()
	if l.edges == nil {
		l.edges, l.partOf = map[uint64]int{}, map[uint64]uint32{}
	}
	deadline := time.After(timeout)
	for l.watermark < ts {
		select {
		case d := <-ms.ch:
			if w := d.GetWatermark(); w != 0 {
				if w < l.watermark {
					t.Fatalf("watermark regressed: %d after %d", w, l.watermark)
				}
				l.watermark = w
			}
			if d.GetResync() {
				l.resyncs = append(l.resyncs, d)
			}
			if d.GetTopology() != nil {
				l.topology = append(l.topology, d)
			}
			ins, err := sampling.DecodeEdges(d.GetInserted())
			if len(d.GetInserted()) > 0 && err != nil {
				t.Fatal(err)
			}
			for _, e := range ins {
				l.edges[e.Src]++
				l.partOf[e.Src] = d.GetPartitionId()
			}
		case err := <-ms.err:
			t.Fatalf("the merged stream ended: %v", err)
		case <-deadline:
			t.Fatalf("watermark %d after %s, want %d", l.watermark, timeout, ts)
		}
	}
}

// now is a PD timestamp: above every write that has returned.
func (sc *SamplingCluster) now(t *testing.T) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ts, err := sc.PD.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

// wantEach checks every src was inserted exactly once (at least once when
// !exact), from partition pid when pid is not 0.
func (l *mergedLog) wantEach(t *testing.T, srcs map[uint64]uint32, exact bool) {
	t.Helper()
	for src, pid := range srcs {
		n := l.edges[src]
		switch {
		case n == 0:
			t.Errorf("the write from %d (partition %d) never arrived before the watermark passed it", src, pid)
		case exact && n != 1:
			t.Errorf("the write from %d arrived %d times, want once", src, n)
		case pid != 0 && l.partOf[src] != pid:
			t.Errorf("the write from %d arrived on partition %d, want %d", src, l.partOf[src], pid)
		}
	}
	for src := range l.edges {
		if _, ok := srcs[src]; !ok {
			t.Errorf("an insert from %d that was never written (a moved row?)", src)
		}
	}
}

func TestOneStreamCoversPartitionsOnOtherNodes(t *testing.T) {
	c := mergedCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	ms := c.subscribeMerged(t, ctx, 1, c.now(t))
	want := map[uint64]uint32{}
	for i := uint64(1); i <= 3; i++ {
		c.writeEdge(t, 1, i)
		c.writeEdge(t, 2, cut+i)
		want[i], want[cut+i] = 1, 2
	}
	var l mergedLog
	ms.until(t, &l, c.now(t), 30*time.Second)
	l.wantEach(t, want, true)
	if len(l.resyncs) != 0 {
		t.Errorf("a subscriber from after every ring's birth was told to resync: %v", l.resyncs)
	}
}

func TestTheMergedStreamFollowsASplitAndAMerge(t *testing.T) {
	c := mergedCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	ms := c.subscribeMerged(t, ctx, 1, c.now(t))
	want := map[uint64]uint32{}
	write := func(pid uint32, src uint64) {
		c.writeEdge(t, pid, src)
		want[src] = pid
	}
	// Rows on both sides of the coming split point, before it.
	write(2, cut+10)
	write(2, cut+2010)
	write(1, 10)
	var l mergedLog
	ms.until(t, &l, c.now(t), 30*time.Second)

	// Split 2 at cut+1000: cut+2010 moves to partition 3, and must not be
	// reported again. Writes after it land on the child and the parent.
	c.SplitPartition(t, 2, 3, cut+1000)
	c.awaitDirectory(t, 1, 2, 3)
	write(3, cut+2020)
	write(2, cut+20)
	write(1, 20)
	ms.until(t, &l, c.now(t), 30*time.Second)

	// Merge 3 back into 2: nothing moved is reported; a write into the
	// donor's old range now lands on the acceptor.
	if err := c.Leader(2).Merge(ctx, 2, 3); err != nil {
		t.Fatal(err)
	}
	c.awaitDirectory(t, 1, 2)
	write(2, cut+2030)
	write(1, 30)
	ms.until(t, &l, c.now(t), 60*time.Second)

	l.wantEach(t, want, true)
	if len(l.resyncs) != 0 {
		t.Errorf("split and merge caused resyncs: %v", l.resyncs)
	}
	var split, merged bool
	for _, d := range l.topology {
		tp := d.GetTopology()
		split = split || (tp.GetKind() == rpc.TopologyEvent_SPLIT && d.GetPartitionId() == 2 && tp.GetOther() == 3 && tp.GetAt() == cut+1000)
		merged = merged || (tp.GetKind() == rpc.TopologyEvent_MERGED_INTO && d.GetPartitionId() == 3 && tp.GetOther() == 2)
	}
	if !split || !merged {
		t.Errorf("topology seen %v: want the split of 2 into 3 and the merge of 3 into 2", l.topology)
	}
}

func TestTheMergedStreamSurvivesAPeerRestart(t *testing.T) {
	c := mergedCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	// The node the merger streams partition 2 from is the one the
	// directory serves it from.
	victim, err := sampling.NewPDRouter(c.PD.Client(), 1).Serve(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	ms := c.subscribeMerged(t, ctx, 1, c.now(t))
	want := map[uint64]uint32{}
	write := func(pid uint32, src uint64) {
		c.writeEdge(t, pid, src)
		want[src] = pid
	}
	write(1, 1)
	write(2, cut+1)
	var l mergedLog
	ms.until(t, &l, c.now(t), 30*time.Second)

	c.Kill(victim)
	c.WaitForLeader(t, 2)
	c.reportAll(t)
	// While the merger's source is down, and while it re-routes.
	write(1, 2)
	write(2, cut+2)
	write(2, cut+3)
	ms.until(t, &l, c.now(t), 60*time.Second)

	c.Restart(t, victim)
	c.reportAll(t)
	write(2, cut+4)
	write(1, 3)
	ms.until(t, &l, c.now(t), 60*time.Second)
	// At least once: a source reopened at its cursor may repeat a change
	// above it, never drop one.
	l.wantEach(t, want, false)
	if len(l.resyncs) != 0 {
		t.Errorf("a peer restart caused resyncs %v; the merger should have moved to a replica whose ring was intact", l.resyncs)
	}
	t.Logf("streamed through the restart of node %d", victim)
}
