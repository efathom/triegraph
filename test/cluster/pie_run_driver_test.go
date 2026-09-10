package clustertest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"

	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
	"triegraph/internal/rpc"
	"triegraph/internal/server"
)

// pieCluster is a cluster whose nodes serve the PIE run service, with a
// handle to each node's service and run registry.
type pieCluster struct {
	*Cluster
	svcs map[uint64]*server.PieService
	runs map[uint64]*server.Runs
}

func startPieCluster(t *testing.T, nodes, parts int, opts ...Option) *pieCluster {
	t.Helper()
	pc := &pieCluster{
		svcs: map[uint64]*server.PieService{},
		runs: map[uint64]*server.Runs{},
	}
	opts = append(opts, WithServices(func(id uint64) []func(*grpc.Server, *cluster.Node) {
		return []func(*grpc.Server, *cluster.Node){
			func(gs *grpc.Server, n *cluster.Node) {
				runs := server.NewRuns(server.RunsOptions{})
				svc := server.NewPieService(n, runs)
				pc.svcs[id] = svc
				pc.runs[id] = runs
				rpc.RegisterPieServer(gs, svc)
			},
		}
	}))
	pc.Cluster = Start(t, nodes, parts, opts...)
	t.Cleanup(func() {
		for _, r := range pc.runs {
			r.CloseAll()
		}
	})
	return pc
}

// THE gate for the run driver: the same algorithm over the same graph must
// give the same answer whether every fragment ran in one process or each ran
// on the node that owns its partition.
//
// It is the shape M3-1 and M3-5 both used, extended one step: M3-1 compared
// two exchanges, M3-5 two control planes, and this compares two places for
// the COMPUTE to happen. Values alone would not be enough — a distributed run
// that shipped twice the boundary volume, or took twice the supersteps, to
// reach the same answer is a different run — so all three are compared.
func TestPieRunDriverMatchesASingleProcessRun(t *testing.T) {
	const parts = 2
	c := startPieCluster(t, 3, parts)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}

	a, b, cv := seedStraddlingCycle(t, ctx, c.Cluster)

	// Distributed: every partition's vertex work runs on the node serving it.
	coord := c.Leader(1)
	if coord == nil {
		t.Fatal("no leader for partition 1 to coordinate from")
	}
	res, err := server.RunPIE(ctx, coord, p.Client(), c.svcs[coord.ID()],
		server.PIERequest{Algorithm: "triegraph.maxid", Version: 1, MaxSupersteps: 50})
	if err != nil {
		t.Fatalf("distributed run: %v", err)
	}
	t.Logf("distributed: values=%d messages=%d supersteps=%d",
		len(res.Values), res.Messages, res.Supersteps)

	if res.Messages == 0 {
		t.Fatal("no boundary message crossed; the partitions never talked, so a correct " +
			"answer here would be luck rather than a distributed run")
	}

	want := maxOf(a, b, cv)
	codec := pie.Uint64Codec{}
	if len(res.Values) != 3 {
		t.Fatalf("got %d values, want 3", len(res.Values))
	}
	for _, v := range []uint64{a, b, cv} {
		raw, ok := res.Values[v]
		if !ok {
			t.Fatalf("vertex %d is missing from the answer", v)
		}
		got, err := codec.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("vertex %d = %d, want the component maximum %d", v, got, want)
		}
	}

	// The other arm: the same graph, every fragment in ONE process, driven by
	// the in-process runtime. This is what the distributed run has to match.
	inproc := runInOneProcess(t, ctx, c.Cluster, p)
	t.Logf("single-process: values=%d messages=%d supersteps=%d",
		len(inproc.Values), inproc.Messages, inproc.Supersteps)

	if len(inproc.Values) != len(res.Values) {
		t.Fatalf("single-process produced %d values, distributed %d",
			len(inproc.Values), len(res.Values))
	}
	for v, w := range inproc.Values {
		raw, ok := res.Values[v]
		if !ok {
			t.Errorf("vertex %d is missing from the distributed answer", v)
			continue
		}
		got, err := codec.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if got != w {
			t.Errorf("vertex %d: single-process %d, distributed %d", v, w, got)
		}
	}
	if inproc.Messages != res.Messages {
		t.Errorf("Messages diverged: single-process %d, distributed %d",
			inproc.Messages, res.Messages)
	}
	if inproc.Supersteps != res.Supersteps {
		t.Errorf("Supersteps diverged: single-process %d, distributed %d",
			inproc.Supersteps, res.Supersteps)
	}

	// Teardown reached every node it started.
	for id, runs := range c.runs {
		if n := runs.Len(); n != 0 {
			t.Errorf("node %d is still holding %d runs after the driver returned", id, n)
		}
	}
}

// runInOneProcess opens every fragment locally and drives them with the
// in-process runtime — the arrangement every PIE test before the run driver
// used, and the reference the distributed run is measured against.
func runInOneProcess(t *testing.T, ctx context.Context, c *Cluster, p *PDCluster) pie.Result[uint64] {
	t.Helper()

	ts, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := p.Client().RefreshDirectory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	resolver := pdOwnerResolver{dir: dir}

	pids := []pie.PartitionID{1, 2}
	frags := make([]pie.FragmentView, 0, len(pids))
	for _, pid := range pids {
		leader := c.Leader(uint32(pid))
		if leader == nil {
			t.Fatalf("no leader for partition %d", pid)
		}
		src := exec.NewKVCursorSource(leader.Store(), 0, uint32(pid), []uint16{9})
		t.Cleanup(src.Close)
		f, err := server.OpenFragment(ctx, leader, src, pid, ts, resolver)
		if err != nil {
			t.Fatalf("open fragment %d: %v", pid, err)
		}
		frags = append(frags, f)
	}

	x := pie.NewInProc[uint64](pids)
	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50},
		pie.NewInProcBarrier[struct{}](pids)).
		Run(ctx, pie.MaxID{}, frags, x.For, x.Release)
	if err != nil {
		t.Fatalf("single-process run: %v", err)
	}
	return res
}

// A coordinator that hosts NO partition of the run must still work, and this
// is the ordinary case rather than a corner: PD's view of which node leads a
// partition is always slightly behind, so the node a query arrives at is
// frequently serving none of the run it drives.
//
// It is also the only shape that catches the start ORDER. The coordinator's
// own run is what creates the barrier every fragment reports to, so it has to
// be started first; a fragment that reports before the barrier exists is
// refused and the run fails outright. When the coordinator happens to host a
// partition the bug hides, because whichever order the nodes are started in,
// its run is usually up in time.
func TestPieRunDriverFromANodeHostingNoPartition(t *testing.T) {
	const parts = 2
	c := startPieCluster(t, 3, parts)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	a, b, cv := seedStraddlingCycle(t, ctx, c.Cluster)

	// With three nodes and two partitions at least one node leads neither.
	leaders := map[uint64]bool{}
	for _, pid := range []uint32{1, 2} {
		if l := c.Leader(pid); l != nil {
			leaders[l.ID()] = true
		}
	}
	var coord *cluster.Node
	for _, n := range c.Nodes() {
		if !leaders[n.ID()] {
			coord = n
			break
		}
	}
	if coord == nil {
		t.Skip("every node leads a partition; this fixture needs one that leads none")
	}
	t.Logf("coordinating from node %d, which leads no partition", coord.ID())

	res, err := server.RunPIE(ctx, coord, p.Client(), c.svcs[coord.ID()],
		server.PIERequest{Algorithm: "triegraph.maxid", Version: 1, MaxSupersteps: 50})
	if err != nil {
		t.Fatalf("run from a node hosting no partition: %v", err)
	}
	if res.Messages == 0 {
		t.Fatal("no boundary message crossed")
	}

	want := maxOf(a, b, cv)
	codec := pie.Uint64Codec{}
	for _, v := range []uint64{a, b, cv} {
		raw, ok := res.Values[v]
		if !ok {
			t.Fatalf("vertex %d is missing from the answer", v)
		}
		got, err := codec.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("vertex %d = %d, want %d", v, got, want)
		}
	}
	for id, runs := range c.runs {
		if n := runs.Len(); n != 0 {
			t.Errorf("node %d is still holding %d runs after the driver returned", id, n)
		}
	}
}

// A node that dies mid-run must surface as a FAILURE within the caller's
// deadline, naming the partition, rather than as a hang.
//
// What it asserts is the bound, not which phase the death lands in. A node
// can be lost while its fragment is still reporting -- where the barrier's
// deadline is the bound, which is the case M3-5 built ErrBarrierInvariant for
// -- or after the run converged but before its answer is collected, where the
// RPC's own deadline is. On a three-vertex fixture the run is short enough
// that either can happen, and the test does not pin which: both are bounded
// failures naming what was lost, and a hang is neither.
//
// The run's deadline is deliberately short relative to the test's own
// timeout, so the two outcomes are distinguishable: a hang blows the outer
// timeout, while a working bound returns well before the inner one. A run
// that beats the kill skips rather than passing, because it proved nothing.
func TestPieRunDriverSurvivesANodeDyingMidRun(t *testing.T) {
	const parts = 2
	c := startPieCluster(t, 3, parts)
	p := StartPD(t, 3)
	setup, cancelSetup := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancelSetup()

	if _, err := p.Client().Bootstrap(setup, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	seedStraddlingCycle(t, setup, c.Cluster)

	// Coordinate from a node that leads a partition, and kill a DIFFERENT
	// node that leads the other one — so the run loses a fragment rather than
	// its coordinator, which is the case the barrier is supposed to report on.
	coord := c.Leader(1)
	victim := c.LeaderID(2)
	if coord == nil || victim == 0 || victim == coord.ID() {
		t.Skip("this run needs two different nodes leading the two partitions")
	}
	t.Logf("coordinating from node %d, killing node %d", coord.ID(), victim)

	runCtx, cancelRun := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelRun()

	type outcome struct {
		err error
		dur time.Duration
	}
	done := make(chan outcome, 1)
	go func() {
		start := time.Now()
		_, err := server.RunPIE(runCtx, coord, p.Client(), c.svcs[coord.ID()],
			server.PIERequest{Algorithm: "triegraph.maxid", Version: 1, MaxSupersteps: 500})
		done <- outcome{err: err, dur: time.Since(start)}
	}()

	// Kill it while the run is in flight. The run is short, so this races the
	// run's own completion; either way the assertion below is about what
	// happens when it does NOT complete.
	time.Sleep(50 * time.Millisecond)
	c.Kill(victim)

	select {
	case o := <-done:
		if o.err == nil {
			// The run beat the kill. That is a legitimate outcome for a
			// three-vertex fixture and not what this test is about, so say so
			// rather than pretending it proved anything.
			t.Skipf("the run completed in %v before the kill landed; nothing was tested", o.dur)
		}
		t.Logf("run failed after %v: %v", o.dur, o.err)
		if o.dur >= 20*time.Second {
			t.Errorf("the run took %v to fail, which is its whole deadline: it hung and "+
				"was cut off rather than being bounded", o.dur)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the run neither finished nor failed after a node died; it hung")
	}
}

// A version this cluster does not have must be refused before a single
// fragment opens. Answering from whichever version a node happens to hold is
// the failure the key exists to prevent, and it is silent: the run succeeds
// and the numbers are wrong.
func TestPieRunDriverRefusesAnUnknownVersion(t *testing.T) {
	const parts = 2
	c := startPieCluster(t, 3, parts)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	seedStraddlingCycle(t, ctx, c.Cluster)

	coord := c.Leader(1)
	_, err := server.RunPIE(ctx, coord, p.Client(), c.svcs[coord.ID()],
		server.PIERequest{Algorithm: "triegraph.maxid", Version: 4, MaxSupersteps: 50})
	if err == nil {
		t.Fatal("a run asked for a version no node has, and succeeded")
	}
	if !containsAll(err.Error(), "version", "4") {
		t.Errorf("err = %v, want it to name the version that is missing", err)
	}
	for id, runs := range c.runs {
		if n := runs.Len(); n != 0 {
			t.Errorf("node %d is holding %d runs after a refused start", id, n)
		}
	}
}

// seedStraddlingCycle writes A(p1) -> B(p2) -> C(p2) -> A, so the cycle
// crosses the boundary in both directions and MaxID cannot converge without
// boundary messages travelling each way.
func seedStraddlingCycle(t *testing.T, ctx context.Context, c *Cluster) (a, b, cv uint64) {
	t.Helper()
	const etype = uint16(9)

	leader1, leader2 := c.Leader(1), c.Leader(2)
	if leader1 == nil || leader2 == nil {
		t.Fatal("both partitions need a leader")
	}

	var err error
	if a, err = leader1.NextVertexID(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if b, err = leader2.NextVertexID(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if cv, err = leader2.NextVertexID(ctx, 2); err != nil {
		t.Fatal(err)
	}

	// Assert the placement really straddles, rather than hoping ShardBounds
	// and NextVertexID agree by construction.
	r1, err := leader1.Range(1)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := leader2.Range(2)
	if err != nil {
		t.Fatal(err)
	}
	if !r1.Contains(a) || !r2.Contains(b) || !r2.Contains(cv) {
		t.Fatalf("fixture does not straddle the boundary: a=%d in [%d,%d), b=%d c=%d in [%d,%d)",
			a, r1.Lo, r1.Hi, b, cv, r2.Lo, r2.Hi)
	}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(leader1.Write(ctx, 1, func(x *kv.Txn) error { return x.CreateVertex(1, a, []uint16{7}) }))
	must(leader2.Write(ctx, 2, func(x *kv.Txn) error {
		if err := x.CreateVertex(2, b, []uint16{7}); err != nil {
			return err
		}
		return x.CreateVertex(2, cv, []uint16{7})
	}))
	// A cross-partition edge's halves live on different partitions, which is
	// only writable this way when they really do.
	must(leader1.Write(ctx, 1, func(x *kv.Txn) error { return x.SetEdgeOut(1, a, etype, b, 0, nil) }))
	must(leader2.Write(ctx, 2, func(x *kv.Txn) error { return x.SetEdgeIn(2, b, etype, a, 0) }))
	must(leader2.Write(ctx, 2, func(x *kv.Txn) error { return x.SetEdgeLocal(2, b, etype, cv, 0, nil) }))
	must(leader2.Write(ctx, 2, func(x *kv.Txn) error { return x.SetEdgeOut(2, cv, etype, a, 0, nil) }))
	must(leader1.Write(ctx, 1, func(x *kv.Txn) error { return x.SetEdgeIn(1, a, etype, cv, 0) }))
	return a, b, cv
}

func maxOf(vs ...uint64) uint64 {
	var m uint64
	for _, v := range vs {
		if v > m {
			m = v
		}
	}
	return m
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !contains(s, sub) {
			return false
		}
	}
	return true
}

func contains(s, sub string) bool { return len(sub) == 0 || indexOf(s, sub) >= 0 }

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

var _ = fmt.Sprintf
