// Command triegraph-bench loads the LDBC SNB dataset and runs the
// Interactive complex reads, timing each (spec §13.4, NFR-1/4).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"sort"
	"time"

	"triegraph/internal/analytics"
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
