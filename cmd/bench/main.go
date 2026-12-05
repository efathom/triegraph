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
	"path/filepath"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"time"

	"triegraph/internal/analytics"
	"triegraph/internal/catalog"
	"triegraph/internal/exec"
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
	case "gate":
		return gate(os.Args[2:])
	case "ssppr":
		return ssppr(os.Args[2:])
	case "sample":
		return sample(os.Args[2:])
	case "stampede":
		return stampede(os.Args[2:])
	case "train-host":
		return trainHostCmd(os.Args[2:])
	case "ogb":
		return ogbCmd(os.Args[2:])
	default:
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: triegraph-bench gen   --out <dir> --scale 1 [--seed 42] [--jobs N]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench load  --data <dir> --input <ldbc-csv-dir>")
	fmt.Fprintln(os.Stderr, "       triegraph-bench query --data <dir> [--repeat N]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench gate  --data <dir> [--reference] [--sources N] [--k 20]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench nfr   --data <dir> [--samples N] [--label Person] [--type KNOWS] [--fanout 1000]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench ssppr --data <dir> --source <vid> [--epsilon] [--k] [--repeat] [--exact]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench sample --data <dir> [--seeds 1024] [--fanout 25,10] [--rounds 50] [--label Person] [--type KNOWS] [--policy uniform|ppr]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench ogb fetch --out <dir>")
	fmt.Fprintln(os.Stderr, "       triegraph-bench ogb load  --input <dir> --data <db-dir> [--batch N] [--workers N] [--managed]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench stampede --data <db-dir> [--factor 10] [--duration 60s] [--label Product] [--type CO_PURCHASED]")
	fmt.Fprintln(os.Stderr, "       triegraph-bench train-host --data <db-dir> [--listen 127.0.0.1:0] [--churn-rate N --churn-log FILE] [--ring-bytes B]")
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
	feats := fs.Int("features", 0, "also write <prefix>_features.npy per vertex file with this many float32 dims (0 = none)")
	_ = fs.Parse(args)
	if *out == "" {
		log.Print("--out is required")
		return 2
	}
	last := time.Now()
	st, err := snbgen.Generate(snbgen.Options{
		Dir: *out, Scale: *scale, Seed: *seed, Jobs: *jobs, Features: *feats,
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
	workers := fs.Int("workers", 0, "edge batches committing concurrently (0: the loader's default)")
	managed := fs.Bool("managed", false, "open the store in Badger's managed mode (versioned; snapshot reads)")
	cpuprofile := fs.String("cpuprofile", "", "write a CPU profile of the load here")
	feats := fs.String("features", "", "feature files as Label=path.npy,... (e.g. Person=sf1/person_0_0_features.npy)")
	_ = fs.Parse(args)
	featureFiles, err := parseFeatureFiles(*feats)
	if err != nil {
		log.Printf("--features: %v", err)
		return 2
	}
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
	n, err := openForLoad(*data, *managed)
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()

	// Progress is called from the edge workers concurrently; last is shared.
	var progMu sync.Mutex
	last := time.Now()
	rep, err := ldbc.Load(*input, n, ldbc.Options{
		BatchSize: *batch,
		Workers:   *workers,
		Features:  featureFiles,
		Progress: func(r ldbc.Report) {
			progMu.Lock()
			defer progMu.Unlock()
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
	fmt.Printf("loaded %d vertices, %d edges in %s (vertices %s, edges %s)\n",
		rep.Vertices, rep.Edges, rep.Elapsed, rep.VertexTime.Round(time.Second), rep.EdgeTime.Round(time.Second))
	if err := markLoaded(*data, *managed); err != nil {
		log.Printf("marking the store's mode: %v", err)
		return 1
	}

	// Build the Tier-1 snapshot here so the load's own cost is reported.
	//
	// It does NOT carry over to a later `query` or `gate`: the Ring is
	// arena-resident and dies with this process, so every subcommand that
	// reads has to rebuild it after opening. See openForRead.
	start := time.Now()
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		log.Printf("snapshot: %v", err)
		return 1
	}
	fmt.Printf("snapshot: %d edges in %s\n", n.SnapshotEdges(), time.Since(start))
	return 0
}

// parseFeatureFiles turns "Label=path,Label=path" into the loader's map.
func parseFeatureFiles(list string) (map[string]string, error) {
	if strings.TrimSpace(list) == "" {
		return nil, nil
	}
	out := map[string]string{}
	for _, entry := range strings.Split(list, ",") {
		label, path, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok || label == "" || path == "" {
			return nil, fmt.Errorf("entry %q is not Label=path", entry)
		}
		out[label] = path
	}
	return out, nil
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
	if err := waitWalkTables(n); err != nil {
		log.Printf("walk tables: %v", err)
		return 1
	}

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

	// The 2-hop expansion reads through the sampler, which is the TIERED
	// path -- the Ring where it covers a vertex, Badger where it does not.
	// Reading raw adjacency cursors instead would measure the storage
	// layer rather than what an expansion in a query actually costs, and
	// NFR-4 is a statement about the latter.
	//
	// NFR-1 is left on the direct read: "point vertex/property read" is a
	// storage metric, and properties do not live in the Ring at all.
	// Restricted to the named edge type, so --type still means what it
	// says: a sampler opened over every type would expand along all of
	// them and report a fan-out the flag never asked for.
	smp, _, err := n.OpenSampler([]uint16{eid}, 0)
	if err != nil {
		log.Printf("open sampler: %v", err)
		return 1
	}
	defer smp.Close()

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
		got, err := expand2(smp, vid, *fanout)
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
func expand2(smp *server.RingSampler, src uint64, fanout int) (int, error) {
	first := neighbours(smp, src, fanout)
	seen := make(map[uint64]struct{}, len(first)*8)
	for _, v := range first {
		for _, w := range neighbours(smp, v, fanout) {
			seen[w] = struct{}{}
		}
	}
	return len(seen), smp.Err()
}

func neighbours(smp *server.RingSampler, src uint64, limit int) []uint64 {
	out := make([]uint64, 0, min(limit, 16))
	smp.OutNeighbors(src, func(w uint64) bool {
		out = append(out, w)
		return len(out) < limit
	})
	return out
}

// expand2Direct is expand2 over raw adjacency cursors -- the storage
// layer, not the tiered path. Only the stampede's W1 loop uses it, because
// that is the path docs/m4-exit-gate.md's leg 3 was measured on; moving it
// onto the sampler changes what those pasted numbers mean and needs the
// products run repeated. It is the slower path, so a PASS on it is not
// flattered.
func expand2Direct(n *server.Node, src uint64, etype uint16, fanout int) (int, error) {
	first, err := directNeighbours(n, src, etype, fanout)
	if err != nil {
		return 0, err
	}
	seen := make(map[uint64]struct{}, len(first)*8)
	for _, v := range first {
		second, err := directNeighbours(n, v, etype, fanout)
		if err != nil {
			return 0, err
		}
		for _, w := range second {
			seen[w] = struct{}{}
		}
	}
	return len(seen), nil
}

func directNeighbours(n *server.Node, src uint64, etype uint16, limit int) ([]uint64, error) {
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

	// Seeded marks a query that takes $personId. The LDBC Interactive
	// complex reads are all seeded on one person, and their cost is
	// bounded by that person's neighbourhood. Without the seed the same
	// pattern joins every person against every friend's messages, so its
	// cost is the size of that output and grows with the dataset without
	// bound -- 7 s on an 87k-vertex graph, and hours at SF10. That is not
	// a slower version of the LDBC query; it is a different question.
	//
	// A seeded query gets a DIFFERENT person per repeat, the way the LDBC
	// driver works from a parameter set. Repeating one vertex would
	// measure that vertex, and in a power-law graph the answer depends
	// enormously on which one it is.
	Seeded bool
}

var interactive = []benchQuery{
	{
		Name: "IC2: friends' recent messages",
		Cypher: `MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Post)
		         WHERE p.id = $personId
		         RETURN f.firstName AS firstName, m.creationDate AS created
		         ORDER BY created DESC LIMIT 20`,
		Seeded: true,
	},
	{
		Name: "IC3: friends in a country",
		Cypher: `MATCH (p:Person)-[:KNOWS]->(f:Person)-[:IS_LOCATED_IN]->(c:City)
		         WHERE p.id = $personId
		         RETURN f.firstName AS firstName, c.name AS city LIMIT 20`,
		Seeded: true,
	},
	{
		// Global, not IC-shaped: no LDBC complex read scans a whole label.
		// Kept because an analytics-shaped query is worth measuring too,
		// and labelled so it is not mistaken for an Interactive number.
		Name: "global: tag counts on posts",
		Cypher: `MATCH (m:Post)-[:HAS_TAG]->(t:Tag)
		         RETURN t.name AS tag, count(*) AS posts
		         ORDER BY posts DESC, tag ASC LIMIT 10`,
	},
	{
		Name: "IC7: who liked my posts",
		Cypher: `MATCH (liker:Person)-[:LIKES]->(m:Post)-[:HAS_CREATOR]->(author:Person)
		         WHERE author.id = $personId
		         RETURN liker.firstName AS liker, count(*) AS likes
		         ORDER BY likes DESC LIMIT 10`,
		Seeded: true,
	},
	{
		Name: "IC8: replies to my posts",
		Cypher: `MATCH (c:Comment)-[:REPLY_OF]->(m:Post)-[:HAS_CREATOR]->(author:Person)
		         WHERE author.id = $personId
		         RETURN c.id AS comment, c.creationDate AS created
		         ORDER BY created DESC LIMIT 20`,
		Seeded: true,
	},
	{
		Name: "IC11: friends working at companies",
		Cypher: `MATCH (p:Person)-[:KNOWS]->(f:Person)-[:WORK_AT]->(o:Company)
		         WHERE p.id = $personId
		         RETURN f.lastName AS lastName, o.name AS company
		         ORDER BY lastName ASC LIMIT 10`,
		Seeded: true,
	},
	{
		// Global by design: this is NFR-5's shape, not an IC read.
		Name: "global triangle: mutual acquaintance (WCOJ)",
		Cypher: `MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a)
		         RETURN count(*) AS triangles`,
	},
}

// openForRead opens a node AND rebuilds its Tier-1 snapshot.
//
// The rebuild is not optional bookkeeping. The Ring lives in an arena in
// memory, so it does not survive the process that built it: a subcommand
// that opens a loaded directory and starts reading has no snapshot at
// all, and measures the cold Badger path while believing it measures the
// tiered one. Every number this harness produced before this existed was
// a cold-path number.
func openForRead(dir string) (*server.Node, error) {
	managed, err := storeIsManaged(dir)
	if err != nil {
		return nil, err
	}
	n, err := server.Open(server.Options{Dir: dir, PID: 1, InMemory: dir == "", Managed: managed})
	if err != nil {
		return nil, err
	}
	if managed {
		log.Print("store is managed: reads are at a timestamp")
	}
	start := time.Now()
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		_ = n.Close()
		return nil, fmt.Errorf("rebuild the Tier-1 snapshot: %w", err)
	}
	log.Printf("snapshot: %d edges in %s", n.SnapshotEdges(), time.Since(start).Round(time.Millisecond))
	return n, nil
}

// waitWalkTables waits for the walk-table build openForRead's rebuild
// started, however long it takes, and says how long that was. A fixed
// grace period is wrong here: on ogbn-products the build runs for 2m09s
// after the Ring is published, and rounds timed while it runs share the
// cores with it -- the first products sampling run did exactly that.
func waitWalkTables(n *server.Node) error {
	start := time.Now()
	if err := n.WaitWalkTables(context.Background()); err != nil {
		return err
	}
	if n.WalkTables() == 0 {
		log.Printf("walk tables: none built after %s; walks resolve live", time.Since(start).Round(time.Millisecond))
		return nil
	}
	log.Printf("walk tables: %d built, waited %s", n.WalkTables(), time.Since(start).Round(time.Millisecond))
	return nil
}

// storeIsManaged reports whether a directory was loaded managed.
//
// A managed and an unmanaged Badger directory are not interchangeable --
// opening one as the other panics deep in Badger on the first read -- and
// the caller of a read-only subcommand should not have to remember which
// flag the load used. The directory's mode marker (kv.ModeFile, or the
// MANAGED file loads wrote before it) is the answer, whoever created it:
// this harness or triegraphd. No marker means unmanaged.
func storeIsManaged(dir string) (bool, error) {
	if dir == "" {
		return false, nil
	}
	state, managed, err := kv.StoredMode(dir)
	if err != nil {
		return false, err
	}
	return state == kv.DirMarked && managed, nil
}

// openForLoad opens a directory to load into, in the mode the load asks
// for. A new directory is marked before Badger opens it; one already
// marked in the other mode is refused rather than loaded into.
func openForLoad(dir string, managed bool) (*server.Node, error) {
	m, err := kv.ResolveMode(dir, false, &managed, &managed)
	if err != nil {
		return nil, err
	}
	return server.Open(server.Options{Dir: dir, PID: 1, Managed: m})
}

// markLoaded records a loaded directory's mode: kv.ModeFile, which every
// reader now consults, and for a managed load the MANAGED file older
// binaries of this harness look for.
func markLoaded(dir string, managed bool) error {
	if err := kv.MarkMode(dir, managed); err != nil {
		return err
	}
	if managed {
		return os.WriteFile(filepath.Join(dir, managedMarker), nil, 0o644)
	}
	return nil
}

// managedMarker is kv.LegacyManagedFile, still written for older readers.
const managedMarker = kv.LegacyManagedFile

func query(args []string) int {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (empty = in-memory)")
	repeat := fs.Int("repeat", 20, "runs per query")
	explain := fs.Bool("explain", false, "print each query's plan instead of timing it")
	_ = fs.Parse(args)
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
	if err := waitWalkTables(n); err != nil {
		log.Printf("walk tables: %v", err)
		return 1
	}

	if *repeat < 1 {
		*repeat = 1
	}

	// The parameter set. Sampled once, before any timing, so the sampling
	// scan is not charged to a query -- and sampled at even stride across
	// the label index rather than taking the first N, because the lowest
	// vids are the hubs in a power-law graph and would make every seeded
	// query measure the worst case.
	seeds, err := personIDs(n, *repeat)
	if err != nil {
		log.Printf("sampling $personId values: %v", err)
		return 1
	}
	if len(seeds) == 0 {
		log.Print("no :Person carries an id property: seeded queries need a loaded LDBC dataset")
		return 1
	}

	if *explain {
		for _, q := range interactive {
			plan, err := n.Explain(q.Cypher)
			if err != nil {
				fmt.Printf("%s\n  FAILED: %v\n\n", q.Name, err)
				continue
			}
			fmt.Printf("%s\n%s\n", q.Name, plan)
		}
		return 0
	}

	fmt.Printf("%-42s %8s %10s %10s %10s\n", "query", "rows", "p50", "p95", "p99")
	failed := 0
	for _, q := range interactive {
		times := make([]time.Duration, 0, *repeat)
		rows := 0
		var qerr error
		for i := 0; i < *repeat; i++ {
			if q.Seeded {
				q.Params = map[string]any{"personId": seeds[i%len(seeds)]}
			}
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

// personIDs samples up to want external Person ids, evenly spread across
// the label index.
//
// It reads the ids through the storage layer rather than through a Cypher
// query on purpose: the query that would fetch them is itself an unseeded
// label scan, which is the thing seeding exists to avoid, and charging it
// to the benchmark would measure the harness.
func personIDs(n *server.Node, want int) ([]int64, error) {
	lid, err := n.Catalog().EnsureLabel("Person")
	if err != nil {
		return nil, err
	}
	idProp, err := n.Catalog().EnsureProp("id")
	if err != nil {
		return nil, err
	}
	var vids []uint64
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		c := x.LabelCursor(n.PID(), lid)
		defer c.Close()
		for !c.AtEnd() {
			vids = append(vids, c.Key())
			c.Next()
		}
		return c.Err()
	}); err != nil {
		return nil, err
	}
	if len(vids) == 0 {
		return nil, nil
	}
	if want < 1 {
		want = 1
	}
	stride := float64(len(vids)) / float64(want)
	if stride < 1 {
		stride = 1
	}

	out := make([]int64, 0, want)
	err = n.Store().ViewAt(0, func(x *kv.Txn) error {
		for i := 0; len(out) < want; i++ {
			at := int(float64(i) * stride)
			if at >= len(vids) {
				break
			}
			v, err := x.Get(kv.VertexPropKey(n.PID(), vids[at], idProp))
			if errors.Is(err, kv.ErrNotFound) {
				continue // a stub minted from an edge file, with no row of its own
			}
			if err != nil {
				return err
			}
			val, err := exec.DecodeValue(v)
			if err != nil {
				return err
			}
			id, ok := val.AsInt()
			if !ok {
				return fmt.Errorf("a Person id is %v, not an integer", val.Kind())
			}
			out = append(out, id)
		}
		return nil
	})
	return out, err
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

	// Rebuilt, not merely opened: OpenSampler only builds a tiered source
	// when a snapshot exists, so without this FORA samples straight out of
	// Badger and the walk-table fast path it is designed around is absent
	// entirely.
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
	if err := waitWalkTables(n); err != nil {
		log.Printf("walk tables: %v", err)
		return 1
	}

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
