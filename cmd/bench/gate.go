package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"runtime/pprof"
	"sort"
	"time"

	"triegraph/internal/analytics"
	"triegraph/internal/kv"
	"triegraph/internal/pie/algo"
	"triegraph/internal/server"
)

// gate scores the M3 exit gate's two correctness legs against a loaded
// graph:
//
//	leg 1  Graphalytics PageRank match  -- epsilon-match against an
//	       independent reference, |s-r| <= eps*|r|
//	leg 2  FORA top-k@20 recall >= 0.95
//
// The third leg (W1 under W2) is not here: it needs a cluster with
// learners attached, so it lives in test/cluster where one can be stood
// up. Measuring it against a single node would report a number for a
// system in which the isolation being tested does not exist.
func gate(args []string) int {
	fs := flag.NewFlagSet("gate", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (required)")
	epsilon := fs.Float64("epsilon", 1e-4, "Graphalytics epsilon-match band")
	damping := fs.Float64("damping", 0.85, "PageRank damping")
	tolerance := fs.Float64("tolerance", 0,
		"PageRank convergence tolerance, relative to the mean score; 0 takes the default")
	iters := fs.Int("iters", 100, "reference power-iteration rounds")
	sources := fs.Int("sources", 20, "SSPPR sources to score recall over")
	k := fs.Int("k", 20, "top-k for recall")
	reference := fs.Bool("reference", true,
		"score PageRank against a dense reference; off asserts only the properties that need none")
	cpuprofile := fs.String("cpuprofile", "", "write a CPU profile here")
	_ = fs.Parse(args)
	if *cpuprofile != "" {
		f, err := os.Create(*cpuprofile)
		if err != nil {
			log.Printf("create profile: %v", err)
			return 1
		}
		defer func() { _ = f.Close() }()
		if err := pprof.StartCPUProfile(f); err != nil {
			log.Printf("start profile: %v", err)
			return 1
		}
		defer pprof.StopCPUProfile()
	}
	if *data == "" {
		log.Print("--data is required")
		return 2
	}

	n, err := openForRead(*data)
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	failed := 0
	if !legPageRank(n, *reference, *damping, *tolerance, *epsilon, *iters) {
		failed++
	}
	if !legFORA(n, *sources, *k) {
		failed++
	}
	fmt.Println()
	fmt.Println("leg 3 (W1 p99 under W2 load) is not scored here: it needs a cluster")
	fmt.Println("with learners. See TestW1IsNotDisturbedByW2OnLearners in test/cluster.")
	if failed > 0 {
		log.Printf("%d of 2 scored legs failed", failed)
		return 1
	}
	return 0
}

// legPageRank scores PageRank over the loaded graph.
//
// With --reference it compares against a dense power iteration written
// independently of the production code, which is the actual Graphalytics
// criterion. Without it, only the properties that need no reference are
// asserted -- the mass sums to one and every vertex is scored. That is a
// WEAKER claim and is printed as such, because a dense reference is
// O(V x iters x degree) and does not fit every graph.
func legPageRank(n *server.Node, reference bool, d, tol, epsilon float64, iters int) bool {
	fmt.Println("leg 1: Graphalytics PageRank")
	start := time.Now()
	out, verts, err := loadOutAdjacency(n)
	if err != nil {
		log.Printf("  reading the graph: %v", err)
		return false
	}
	fmt.Printf("  graph            %d vertices, %d out-edges, read in %s\n",
		len(verts), countEdges(out), time.Since(start).Round(time.Millisecond))

	// The engine's answer, through the same code a CALL would run.
	runStart := time.Now()
	got, err := pageRankViaEngine(n, d, tol)
	if err != nil {
		log.Printf("  running PageRank: %v", err)
		return false
	}
	fmt.Printf("  engine           %d scores in %s\n", len(got), time.Since(runStart).Round(time.Millisecond))

	var sum float64
	for _, s := range got {
		sum += s
	}
	// The residual is bounded by the tolerance, not by machine epsilon:
	// residue below the cutoff is discarded, losing at most tol*d/(1-d)
	// in total once the cutoff is scaled by 1/N. At the default 1e-6 with
	// d=0.85 that is 5.7e-6; the band below is generous against the
	// worst case rather than the typical one.
	massBand := 1e-3
	fmt.Printf("  mass             %.9f (band %.0e)\n", sum, massBand)
	ok := true
	if math.Abs(sum-1) > massBand {
		fmt.Printf("  FAIL             scores sum to %.9f, want 1\n", sum)
		ok = false
	}
	if len(got) != len(verts) {
		fmt.Printf("  FAIL             %d scores for %d vertices\n", len(got), len(verts))
		ok = false
	}

	if !reference {
		fmt.Println("  NOTE             no reference comparison; this is a weaker claim")
		fmt.Println("                   than the epsilon match and is not the Graphalytics gate")
		return ok
	}

	refStart := time.Now()
	want := algo.PowerIterationPageRank(out, verts, d, iters)
	fmt.Printf("  reference        %d iterations in %s\n", iters, time.Since(refStart).Round(time.Millisecond))

	worst, worstAt := 0.0, uint64(0)
	bad := 0
	for v, w := range want {
		g, present := got[v]
		if !present {
			bad++
			continue
		}
		if w == 0 {
			continue
		}
		rel := math.Abs(g-w) / math.Abs(w)
		if rel > worst {
			worst, worstAt = rel, v
		}
		if rel > epsilon {
			bad++
		}
	}
	fmt.Printf("  worst rel err    %.3g at vertex %d (band %.3g)\n", worst, worstAt, epsilon)
	if bad > 0 {
		fmt.Printf("  FAIL             %d of %d vertices outside the epsilon band\n", bad, len(want))
		return false
	}
	fmt.Println("  PASS")
	return ok
}

// legFORA scores SSPPR recall@k against exact PPR over several sources.
//
// The distribution is printed, not just the mean: the gate is >= 0.95,
// and a mean that passes while a quarter of the sources fail is not a
// pass.
func legFORA(n *server.Node, sources, k int) bool {
	fmt.Println()
	fmt.Println("leg 2: FORA top-k recall")
	smp, m, err := n.OpenSampler(nil, 0)
	if err != nil {
		log.Printf("  open sampler: %v", err)
		return false
	}
	defer smp.Close()

	vcount, err := n.VertexCount()
	if err != nil || vcount == 0 {
		log.Printf("  vertex count: %v (%d)", err, vcount)
		return false
	}
	seeds, err := sampleVIDs(n, sources)
	if err != nil {
		log.Printf("  sampling sources: %v", err)
		return false
	}
	if len(seeds) == 0 {
		log.Print("  no vertices to seed from")
		return false
	}

	cfg := analytics.SSPPRConfig{
		Alpha: 0.2, Epsilon: 0.5,
		Delta: 1 / float64(vcount), Pf: 1 / float64(vcount),
		Tuner: analytics.NewTuner(1.0),
	}
	recalls := make([]float64, 0, len(seeds))
	degenerate := 0
	for i, src := range seeds {
		exact := analytics.ExactPPR(smp, src, cfg.Alpha)
		// A source that cannot reach k vertices has no top-k to be right
		// or wrong about, and RecallAtK returns 0 for it by design ("a
		// gate cannot pass by having too few candidates to be wrong
		// about"). Scoring it would measure the source's degree, not the
		// estimator, so it is counted and excluded rather than failed.
		if len(exact) < k {
			degenerate++
			continue
		}
		est, _ := analytics.FORA(smp, src, vcount, m, cfg, rand.New(rand.NewPCG(uint64(i), 7)))
		if err := smp.Err(); err != nil {
			log.Printf("  sampler: %v", err)
			return false
		}
		recalls = append(recalls, analytics.RecallAtK(est, exact, k))
	}
	if len(recalls) == 0 {
		fmt.Printf("  FAIL             every one of %d sources reaches fewer than %d vertices\n",
			len(seeds), k)
		return false
	}
	sort.Float64s(recalls)

	var total float64
	below := 0
	for _, r := range recalls {
		total += r
		if r < 0.95 {
			below++
		}
	}
	mean := total / float64(len(recalls))
	fmt.Printf("  sources          %d scored, %d skipped (fewer than %d vertices reachable)\n",
		len(recalls), degenerate, k)
	fmt.Printf("  recall@%-2d       min %.3f  p50 %.3f  mean %.3f  max %.3f\n",
		k, recalls[0], recalls[len(recalls)/2], mean, recalls[len(recalls)-1])
	if below > 0 {
		fmt.Printf("  FAIL             %d of %d sources below 0.95\n", below, len(recalls))
		return false
	}
	fmt.Println("  PASS")
	return true
}

// loadOutAdjacency reads the whole out-adjacency into memory for the
// reference. It is only affordable at moderate scale, which is why the
// reference is optional.
// It DEDUPLICATES (src, dst): an adjacency cursor collapses parallel
// edges, so a vertex with two edges to the same neighbour under different
// types has out-degree one to the engine. A reference that counted them
// separately would divide that vertex's rank by two instead of one and
// disagree with the engine everywhere downstream -- not by much, but by
// far more than an epsilon match allows.
func loadOutAdjacency(n *server.Node) (map[uint64][]uint64, []uint64, error) {
	out := map[uint64][]uint64{}
	seen := map[uint64]bool{}
	pairs := map[[2]uint64]bool{}
	err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.AdjOutPrefix(n.PID(), 0, 0)[:kv.HdrLen], func(key, _ []byte) error {
			if len(key) < kv.AdjKeyLen {
				return nil
			}
			pid, tag, src, _, dst, _ := kv.ParseAdjKey(key)
			if pid != n.PID() || tag != kv.TagAdjOut {
				return nil
			}
			seen[src], seen[dst] = true, true
			if pairs[[2]uint64{src, dst}] {
				return nil
			}
			pairs[[2]uint64{src, dst}] = true
			out[src] = append(out[src], dst)
			return nil
		})
	})
	if err != nil {
		return nil, nil, err
	}
	verts := make([]uint64, 0, len(seen))
	for v := range seen {
		verts = append(verts, v)
	}
	sort.Slice(verts, func(i, j int) bool { return verts[i] < verts[j] })
	return out, verts, nil
}

func countEdges(out map[uint64][]uint64) int {
	n := 0
	for _, d := range out {
		n += len(d)
	}
	return n
}

// pageRankViaEngine runs PageRank the way a client would: through the
// CALL surface, so the gate scores the path that actually ships rather
// than the algorithm package in isolation.
func pageRankViaEngine(n *server.Node, d, tol float64) (map[uint64]float64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	res, err := n.Run(ctx,
		"CALL triegraph.pagerank.global({damping: $d, tolerance: $t}) YIELD vid, score RETURN vid, score",
		map[string]any{"d": d, "t": tol})
	if err != nil {
		return nil, err
	}
	defer res.Close()

	out := map[uint64]float64{}
	for res.Next() {
		row := res.Row()
		if len(row) != 2 {
			return nil, fmt.Errorf("PageRank returned %d columns, want 2", len(row))
		}
		vid, ok := row[0].(int64)
		if !ok {
			return nil, fmt.Errorf("vid is %T, not an int64", row[0])
		}
		score, ok := row[1].(float64)
		if !ok {
			return nil, fmt.Errorf("score is %T, not a float64", row[1])
		}
		out[uint64(vid)] = score
	}
	return out, res.Err()
}

// sampleVIDs picks vertices evenly across the vertex-stub keyspace.
//
// Evenly, not the first n: ids are allocated in insertion order and the
// low ones are the hubs in a skewed graph, so the first n sources would
// score recall on the easiest -- or hardest -- cases rather than a
// representative spread.
func sampleVIDs(n *server.Node, want int) ([]uint64, error) {
	var all []uint64
	err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.VertexStubKey(n.PID(), 0)[:kv.HdrLen], func(key, _ []byte) error {
			if len(key) != kv.StubKeyLen {
				return nil
			}
			all = append(all, binary.BigEndian.Uint64(key[5:]))
			return nil
		})
	})
	if err != nil && !errors.Is(err, kv.ErrNotFound) {
		return nil, err
	}
	if len(all) == 0 || want < 1 {
		return nil, nil
	}
	if len(all) <= want {
		return all, nil
	}
	stride := float64(len(all)) / float64(want)
	out := make([]uint64, 0, want)
	for i := 0; i < want; i++ {
		out = append(out, all[int(float64(i)*stride)])
	}
	return out, nil
}
