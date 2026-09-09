// Command triegraph-bench loads the LDBC SNB dataset and runs the
// Interactive complex reads, timing each (spec §13.4, NFR-1/4).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"sort"
	"time"

	"triegraph/internal/analytics"
	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/ldbc"
	"triegraph/internal/obs"
	"triegraph/internal/server"
	"triegraph/internal/snbgen"
)

func main() { os.Exit(run()) }

func run() int {
	if len(os.Args) < 2 {
		usage()
		return 2
	}
	switch os.Args[1] {
	case "gen":
		return gen(os.Args[2:])
	case "load":
		return load(os.Args[2:])
	case "query":
		return query(os.Args[2:])
	case "nfr":
		return nfr(os.Args[2:])
	case "ssppr":
		return ssppr(os.Args[2:])
	default:
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: triegraph-bench gen   --out <dir> --scale 1 [--seed 42] [--jobs N]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench load  --data <dir> --input <ldbc-csv-dir>")
	fmt.Fprintln(os.Stderr, "       triegraph-bench query --data <dir> [--repeat N]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench nfr   --data <dir> [--samples N] [--label Person] [--type KNOWS] [--fanout 1000]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench ssppr --data <dir> --source <vid> [--epsilon] [--k] [--repeat] [--exact]")
}

// gen writes a synthetic LDBC-SNB-shaped dataset. It is not LDBC datagen
// and its output is not the SF10 gate; see internal/snbgen's doc comment
// for exactly which properties it reproduces and which it does not.
func gen(args []string) int {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	out := fs.String("out", "", "output directory (required)")
	scale := fs.Float64("scale", 1, "scale factor; 1.0 is the SF1 base")
	seed := fs.Uint64("seed", snbgen.DefaultSeed, "generator seed")
	jobs := fs.Int("jobs", 0, "concurrent files (0 = GOMAXPROCS)")
	_ = fs.Parse(args)
	if *out == "" {
		log.Print("--out is required")
		return 2
	}
	last := time.Now()
	st, err := snbgen.Generate(snbgen.Options{
		Dir: *out, Scale: *scale, Seed: *seed, Jobs: *jobs,
		Progress: func(s snbgen.Stats) {
			if time.Since(last) < 5*time.Second {
				return
			}
			last = time.Now()
			log.Printf("generated %d vertices, %d edges, %d MiB",
				s.Vertices, s.Edges, s.Bytes>>20)
		},
	})
	if err != nil {
		log.Printf("gen: %v", err)
		return 1
	}
	fmt.Printf("generated %d vertices, %d edges, %d MiB in %s\n",
		st.Vertices, st.Edges, st.Bytes>>20, st.Elapsed)
	fmt.Printf("NOTE: synthetic generator, scale %g, seed %d -- not the LDBC SF10 gate\n",
		*scale, *seed)
	return 0
}

func load(args []string) int {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (required: an in-memory load is discarded)")
	input := fs.String("input", "", "LDBC CSV directory")
	batch := fs.Int("batch", 10_000, "rows per write transaction")
	_ = fs.Parse(args)
	if *input == "" {
		log.Print("--input is required")
		return 2
	}
	if *data == "" {
		// The old default opened an in-memory node, loaded SF10 into it and
		// then dropped the whole thing on exit.
		log.Print("--data is required: a load with no storage directory is discarded on exit")
		return 2
	}
	n, err := server.Open(server.Options{Dir: *data, PID: 1})
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	last := time.Now()
	rep, err := ldbc.Load(*input, n, ldbc.Options{
		BatchSize: *batch,
		Progress: func(r ldbc.Report) {
			if time.Since(last) < 5*time.Second {
				return
			}
			last = time.Now()
			log.Printf("loaded %d vertices, %d edges", r.Vertices, r.Edges)
		},
	})
	if err != nil {
		log.Printf("load: %v", err)
		return 1
	}
	fmt.Printf("loaded %d vertices, %d edges in %s\n", rep.Vertices, rep.Edges, rep.Elapsed)

	// Build the Tier-1 snapshot so `query` measures the tiered read path
	// rather than a cold Badger-only one.
	start := time.Now()
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		log.Printf("snapshot: %v", err)
		return 1
	}
	fmt.Printf("snapshot: %d edges in %s\n", n.SnapshotEdges(), time.Since(start))
	return 0
}

// nfr measures NFR-1 and NFR-4 from the system design specification:
//
//	NFR-1  point vertex/property read      p50 < 1 ms,  p99 < 5 ms
//	NFR-4  2-hop expansion, fan-out <= 1k  p99 < 50 ms
//
// It is a separate subcommand from `query` because the two measure
// different things and only one of them is an NFR. The IC-shaped queries
// in `query` are unseeded: they join every person against every friend's
// messages, so their cost is the size of that output and grows with the
// dataset without bound. NFR-4 is explicitly a *bounded* expansion from a
// seed vertex, which is the shape an interactive read actually has, and
// measuring it through an unseeded scan would report a number that has
// nothing to do with the target.
func nfr(args []string) int {
	fs := flag.NewFlagSet("nfr", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (empty = in-memory)")
	samples := fs.Int("samples", 1000, "seed vertices to measure")
	label := fs.String("label", "Person", "label to seed from")
	etype := fs.String("type", "KNOWS", "edge type to expand")
	fanout := fs.Int("fanout", 1000, "per-hop fan-out cap (NFR-4 says 1k)")
	_ = fs.Parse(args)
	if *samples < 1 {
		*samples = 1
	}

	n, err := server.Open(server.Options{Dir: *data, PID: 1, InMemory: *data == ""})
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	cat := n.Catalog()
	lid, err := cat.EnsureLabel(*label)
	if err != nil {
		log.Printf("label %s: %v", *label, err)
		return 1
	}
	eid, err := cat.EnsureEdgeType(*etype)
	if err != nil {
		log.Printf("edge type %s: %v", *etype, err)
		return 1
	}

	seeds, err := sampleSeeds(n, lid, *samples)
	if err != nil {
		log.Printf("sampling seeds: %v", err)
		return 1
	}
	if len(seeds) == 0 {
		log.Printf("no vertices carry label %s: nfr needs a loaded graph", *label)
		return 1
	}

	props, err := propIDs(cat, *label)
	if err != nil {
		log.Printf("properties: %v", err)
		return 1
	}

	read := make([]time.Duration, 0, len(seeds))
	var readBytes int64
	for _, vid := range seeds {
		start := time.Now()
		b, err := readVertex(n, vid, props)
		read = append(read, time.Since(start))
		if err != nil {
			log.Printf("point read of %d: %v", vid, err)
			return 1
		}
		readBytes += b
	}

	hop := make([]time.Duration, 0, len(seeds))
	var reached int64
	for _, vid := range seeds {
		start := time.Now()
		got, err := expand2(n, vid, eid, *fanout)
		hop = append(hop, time.Since(start))
		if err != nil {
			log.Printf("expansion from %d: %v", vid, err)
			return 1
		}
		reached += int64(got)
	}

	sort.Slice(read, func(i, j int) bool { return read[i] < read[j] })
	sort.Slice(hop, func(i, j int) bool { return hop[i] < hop[j] })

	fmt.Printf("seeds            %d of label %s\n", len(seeds), *label)
	fmt.Printf("NFR-1 point read p50 %v  p99 %v   (target p50 < 1ms, p99 < 5ms)\n",
		pct(read, 0.50), pct(read, 0.99))
	fmt.Printf("      properties %d per vertex, %d bytes read\n", len(props), readBytes)
	fmt.Printf("NFR-4 2-hop      p50 %v  p99 %v   (target p99 < 50ms)\n",
		pct(hop, 0.50), pct(hop, 0.99))
	fmt.Printf("      over %s, fan-out cap %d, %d vertices reached (%.1f per seed)\n",
		*etype, *fanout, reached, float64(reached)/float64(len(seeds)))
	if pass(pct(read, 0.50), time.Millisecond) && pass(pct(read, 0.99), 5*time.Millisecond) {
		fmt.Println("NFR-1 PASS")
	} else {
		fmt.Println("NFR-1 FAIL")
	}
	if pass(pct(hop, 0.99), 50*time.Millisecond) {
		fmt.Println("NFR-4 PASS")
	} else {
		fmt.Println("NFR-4 FAIL")
	}
	return 0
}

func pass(got, target time.Duration) bool { return got < target }

// sampleSeeds walks the label index and keeps up to n vertices spread
// across it, rather than the first n: the first n are the lowest vids,
// which in a skewed graph are the hubs, and would turn a latency
// measurement into a measurement of the hubs alone.
func sampleSeeds(n *server.Node, label uint16, want int) ([]uint64, error) {
	var all []uint64
	err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		c := x.LabelCursor(n.PID(), label)
		defer c.Close()
		for !c.AtEnd() {
			all = append(all, c.Key())
			c.Next()
		}
		return c.Err()
	})
	if err != nil {
		return nil, err
	}
	if len(all) <= want {
		return all, nil
	}
	out := make([]uint64, 0, want)
	stride := float64(len(all)) / float64(want)
	for i := 0; i < want; i++ {
		out = append(out, all[int(float64(i)*stride)])
	}
	return out, nil
}

// propIDs resolves the property ids a vertex of this label carries.
func propIDs(cat *catalog.KV, label string) ([]uint16, error) {
	names, ok := labelProps[label]
	if !ok {
		return nil, fmt.Errorf("no property list for label %s", label)
	}
	out := make([]uint16, 0, len(names))
	for _, name := range names {
		id, err := cat.EnsureProp(name)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

// labelProps names the properties a point read fetches. NFR-1 is "point
// vertex/property read", so the measurement reads a whole vertex, not one
// column: reading a single column would report the cost of one Badger Get
// and call it the cost of materialising a vertex.
var labelProps = map[string][]string{
	"Person":  {"firstName", "lastName", "gender", "birthday", "locationIP", "browserUsed", "creationDate"},
	"Post":    {"imageFile", "locationIP", "browserUsed", "language", "content", "creationDate", "length"},
	"Comment": {"locationIP", "browserUsed", "content", "creationDate", "length"},
	"Forum":   {"title", "creationDate"},
	"Place":   {"name", "url", "type"},
	"Tag":     {"name", "url"},
}

// readVertex fetches every property of one vertex, returning the bytes
// read. A missing property is not an error: LDBC leaves columns empty.
func readVertex(n *server.Node, vid uint64, props []uint16) (int64, error) {
	var total int64
	err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		for _, p := range props {
			v, err := x.Get(kv.VertexPropKey(n.PID(), vid, p))
			if errors.Is(err, kv.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			total += int64(len(v))
		}
		return nil
	})
	return total, err
}

// expand2 walks two hops from src, capping the fan-out at each hop, and
// returns how many distinct vertices the second hop reached. The cap is
// NFR-4's own: it names a bounded expansion, and an uncapped one over a
// hub would measure the hub's degree rather than the traversal.
func expand2(n *server.Node, src uint64, etype uint16, fanout int) (int, error) {
	first, err := neighbours(n, src, etype, fanout)
	if err != nil {
		return 0, err
	}
	seen := make(map[uint64]struct{}, len(first)*8)
	for _, v := range first {
		second, err := neighbours(n, v, etype, fanout)
		if err != nil {
			return 0, err
		}
		for _, w := range second {
			seen[w] = struct{}{}
		}
	}
	return len(seen), nil
}

func neighbours(n *server.Node, src uint64, etype uint16, limit int) ([]uint64, error) {
	c, err := n.Store().NewAdjCursor(0, n.PID(), src, etype)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	out := make([]uint64, 0, min(limit, 16))
	for !c.AtEnd() && len(out) < limit {
		out = append(out, c.Key())
		c.Next()
	}
	return out, c.Err()
}

// benchQuery is one measured query. The set is the subset of the LDBC SNB
// Interactive complex reads that M1 can plan: single-hop and two-hop
// patterns with aggregation and ordering. Variable-length paths (IC5, IC6,
// IC13, IC14) and relationship properties (IC1's knows.creationDate) need
// planner work that is not in M1, and are listed here so the gap is visible
// rather than implied by their absence.
type benchQuery struct {
	Name   string
	Cypher string
	Params map[string]any
}

var interactive = []benchQuery{
	{
		Name: "IC2-shape: friends' recent messages",
		Cypher: `MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Post)
		         RETURN f.firstName AS firstName, m.creationDate AS created
		         ORDER BY created DESC LIMIT 20`,
	},
	{
		Name: "IC3-shape: friends in a country",
		Cypher: `MATCH (p:Person)-[:KNOWS]->(f:Person)-[:IS_LOCATED_IN]->(c:City)
		         RETURN f.firstName AS firstName, c.name AS city LIMIT 20`,
	},
	{
		Name: "IC4-shape: tag counts on posts",
		Cypher: `MATCH (m:Post)-[:HAS_TAG]->(t:Tag)
		         RETURN t.name AS tag, count(*) AS posts
		         ORDER BY posts DESC, tag ASC LIMIT 10`,
	},
	{
		Name: "IC7-shape: who liked my posts",
		Cypher: `MATCH (liker:Person)-[:LIKES]->(m:Post)-[:HAS_CREATOR]->(author:Person)
		         RETURN author.firstName AS author, count(*) AS likes
		         ORDER BY likes DESC LIMIT 10`,
	},
	{
		Name: "IC8-shape: replies to my posts",
		Cypher: `MATCH (c:Comment)-[:REPLY_OF]->(m:Post)-[:HAS_CREATOR]->(author:Person)
		         RETURN author.firstName AS author, c.creationDate AS created
		         ORDER BY created DESC LIMIT 20`,
	},
	{
		Name: "IC11-shape: friends working at companies",
		Cypher: `MATCH (p:Person)-[:KNOWS]->(f:Person)-[:WORK_AT]->(o:Company)
		         RETURN f.lastName AS lastName, o.name AS company
		         ORDER BY lastName ASC LIMIT 10`,
	},
	{
		Name: "triangle: mutual acquaintance (WCOJ)",
		Cypher: `MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a)
		         RETURN count(*) AS triangles`,
	},
}

func query(args []string) int {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (empty = in-memory)")
	repeat := fs.Int("repeat", 20, "runs per query")
	_ = fs.Parse(args)
	n, err := server.Open(server.Options{Dir: *data, PID: 1, InMemory: *data == ""})
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	if *repeat < 1 {
		*repeat = 1
	}
	fmt.Printf("%-42s %8s %10s %10s %10s\n", "query", "rows", "p50", "p95", "p99")
	failed := 0
	for _, q := range interactive {
		times := make([]time.Duration, 0, *repeat)
		rows := 0
		var qerr error
		for i := 0; i < *repeat; i++ {
			start := time.Now()
			got, err := runOnce(n, q)
			elapsed := time.Since(start)
			// Emission call site for obs.QueryDuration (op per query
			// shape; only ~7 shapes exist, so cardinality is bounded).
			obs.ObserveQuery(q.Name, "bench", elapsed.Seconds())
			if err != nil {
				qerr = err
				break
			}
			times = append(times, elapsed)
			rows = got
		}
		if qerr != nil {
			fmt.Printf("%-42s %8s %s\n", q.Name, "-", "FAILED: "+qerr.Error())
			failed++
			continue
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		fmt.Printf("%-42s %8d %10s %10s %10s\n", q.Name, rows,
			pct(times, 0.50), pct(times, 0.95), pct(times, 0.99))
	}
	if failed > 0 {
		log.Printf("%d of %d queries failed", failed, len(interactive))
		return 1
	}
	return 0
}

func runOnce(n *server.Node, q benchQuery) (int, error) {
	res, err := n.Run(context.Background(), q.Cypher, q.Params)
	if err != nil {
		return 0, err
	}
	defer res.Close()
	rows := 0
	for res.Next() {
		rows++
	}
	return rows, res.Err()
}

// pct is the nearest-rank percentile. Reporting times[len-1] as "p99" over
// a handful of samples reports the maximum and calls it a tail latency.
func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted))*p+0.5) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i].Round(time.Microsecond)
}

// ssppr is the M3 exit-gate measurement: FORA over a real (or in-memory)
// node, reporting the push/walk work split, p50/p99 latency, the snapshot
// fast-path hit rate, and materialized runs/bytes -- the numbers the spec
// needs to size maxPinnedRuns and the arena segment against a real
// workload rather than a guess.
func ssppr(args []string) int {
	fs := flag.NewFlagSet("ssppr", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (empty = in-memory)")
	source := fs.Uint64("source", 0, "source vertex id")
	epsilon := fs.Float64("epsilon", 0.5, "relative error")
	k := fs.Int("k", 20, "top-k for the recall measurement")
	repeat := fs.Int("repeat", 20, "runs to time")
	exact := fs.Bool("exact", false, "also compute exact PPR and report recall@k (slow)")
	_ = fs.Parse(args)
	if *repeat < 1 {
		*repeat = 1
	}

	n, err := server.Open(server.Options{Dir: *data, PID: 1, InMemory: *data == ""})
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	// A pinned cost ratio, so repeated runs are comparable. A learning
	// tuner would make run 20 do different work than run 1 and turn the
	// reported percentiles into a measurement of the tuner rather than of
	// FORA.
	tuner := analytics.NewTuner(1.0)

	smp, m, err := n.OpenSampler(nil, 0)
	if err != nil {
		log.Printf("open sampler: %v", err)
		return 1
	}
	defer smp.Close()
	mSource := smp.EdgeCountSource()

	vcount, err := n.VertexCount()
	if err != nil {
		log.Printf("vertex count: %v", err)
		return 1
	}
	// Delta and Pf are 1/vcount, so an empty partition makes both +Inf, W
	// NaN and r_max NaN. That currently limps through only because
	// uint64(math.Ceil(NaN)) happens to be 0 on this platform -- Go leaves
	// the result of an out-of-range float-to-integer conversion
	// implementation-defined -- and it would report a clean run over a
	// graph that does not exist. Fail loudly instead.
	if vcount == 0 {
		log.Printf("no vertices in --data %q: ssppr needs a loaded graph, "+
			"since Delta and Pf are 1/vertices and would be infinite", *data)
		return 1
	}
	cfg := analytics.SSPPRConfig{
		Alpha: 0.2, Epsilon: *epsilon,
		Delta: 1 / float64(vcount), Pf: 1 / float64(vcount),
		Tuner: tuner,
	}

	times := make([]time.Duration, 0, *repeat)
	var last map[uint64]float64
	var res analytics.Result
	for i := 0; i < *repeat; i++ {
		start := time.Now()
		last, res = analytics.FORA(smp, *source, vcount, m,
			cfg, rand.New(rand.NewPCG(uint64(i), 7)))
		times = append(times, time.Since(start))
		if err := smp.Err(); err != nil {
			log.Printf("sampler: %v", err)
			return 1
		}
		obs.ObserveSSPPR(res.PushEdges, res.WalkSteps, res.RMax,
			res.PushDuration.Seconds(), res.WalkDuration.Seconds())
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })

	fmt.Printf("vertices        %d\n", vcount)
	fmt.Printf("edges (m)       %d (%s)\n", m, mSource)
	fmt.Printf("r_max           %g (%s)\n", res.RMax, res.RMaxSource)
	fmt.Printf("push edges      %d\n", res.PushEdges)
	fmt.Printf("walks / steps   %d / %d\n", res.Walks, res.WalkSteps)
	fmt.Printf("p50 / p99       %v / %v\n", pct(times, 0.50), pct(times, 0.99))
	fmt.Printf("fast-path hits  %d\n", smp.FastPathHits())
	fmt.Printf("materialized    %d runs, %d bytes\n",
		smp.MaterializedRuns(), smp.MaterializedBytes())

	if *exact {
		ref := analytics.ExactPPR(smp, *source, cfg.Alpha)
		fmt.Printf("recall@%d       %.3f\n", *k, analytics.RecallAtK(last, ref, *k))
	}
	return 0
}
