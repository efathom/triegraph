package server

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"

	"triegraph/internal/pie"
	"triegraph/internal/pie/algo"
)

// RunConfig is everything one partition's fragment loop needs, assembled by
// the node that hosts it.
type RunConfig struct {
	RunID string
	// Params is the algorithm's configuration, encoded by whoever asked for
	// the run and decoded by the registry entry that will use it. Nothing in
	// between interprets it.
	Params []byte
	// Frag is this partition's view, already opened at the run's read
	// timestamp.
	Frag pie.FragmentView
	Self pie.PartitionID
	// All is every participant, so the exchange can address them.
	All []pie.PartitionID
	// Place resolves a partition to the node serving it.
	Place pie.Placement
	// Dial opens a Pie client to a node, for boundary messages.
	Dial func(pie.NodeID) (PiePeer, error)
	// LocalServer is this run's server on this node: where this fragment's
	// inbox lives, and what its Recv reads. Unused by a Local run, which has
	// no wire.
	LocalServer *PieServer
	// Coordinator is the client for Report and AwaitRelease.
	Coordinator   PiePeer
	MaxSupersteps uint64
	// Local selects in-process transports instead of gRPC ones: one
	// InProc exchange and one InProcBarrier, for a run whose only fragment
	// lives in this process.
	//
	// It is a flag on the config rather than a second registry, so the
	// algorithm and its codecs are bound in exactly ONE place. A single-node
	// CALL and a distributed one must run the same algorithm; two bindings
	// is how they would stop.
	//
	// Only valid for a single-fragment run (len(All) == 1). Each build makes
	// its own barrier, so several local fragments would each get a private
	// one and none would ever settle.
	Local bool
}

// Build constructs one partition's Runner.
type Build func(RunConfig) (Runner, error)

// registry maps (name, version) to a builder.
//
// Keyed by BOTH, per the run driver's design decision B2. A node that does
// not recognise the pair refuses the run: producing an answer from a
// different implementation than the coordinator asked for is precisely the
// failure the version exists to prevent, and M3-3's own history has a worked
// example — switching PageRank from the self-loop dangling convention to
// Graphalytics uniform redistribution moved the isolated vertex on the
// reference fixture from ~0.036 to exactly 0.2, a gap no epsilon-match
// survives and one a mixed cluster would silently average.
var registry = struct {
	mu sync.RWMutex
	m  map[algoKey]Build
}{m: map[algoKey]Build{}}

type algoKey struct {
	name    string
	version uint32
}

// Register adds an algorithm under a name and version.
//
// It PANICS on a duplicate rather than returning an error, because there is
// no caller to hand one to: registration happens in init, and a silent
// last-wins would pick an implementation by import order — which is to say,
// by accident, differently on different builds.
func Register(name string, version uint32, b Build) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	k := algoKey{name: name, version: version}
	if _, ok := registry.m[k]; ok {
		panic(fmt.Sprintf("server: algorithm %q version %d is registered twice", name, version))
	}
	registry.m[k] = b
}

// Lookup returns the builder for a name and version.
//
// The two failures are reported differently on purpose. An unknown NAME is a
// typo or a coordinator built against a newer catalogue, so the error lists
// what this node does know. An unknown VERSION of a known name is a cluster
// mid-upgrade, which is a different thing to go and look at — and neither is
// diagnosable from "not found".
func Lookup(name string, version uint32) (Build, error) {
	registry.mu.RLock()
	defer registry.mu.RUnlock()

	if b, ok := registry.m[algoKey{name: name, version: version}]; ok {
		return b, nil
	}

	var known []uint32
	for k := range registry.m {
		if k.name == name {
			known = append(known, k.version)
		}
	}
	if len(known) > 0 {
		slices.Sort(known)
		return nil, fmt.Errorf("server: algorithm %q version %d is unknown on this node; it has %v",
			name, version, known)
	}

	names := map[string]bool{}
	for k := range registry.m {
		names[k.name] = true
	}
	list := make([]string, 0, len(names))
	for n := range names {
		list = append(list, n)
	}
	sort.Strings(list)
	return nil, fmt.Errorf("server: no algorithm %q on this node; it knows %v", name, list)
}

// EncodeParams and DecodeParams carry an algorithm's configuration.
//
// JSON, not a hand-rolled binary encoding: params are a handful of scalars
// set once per run, never a hot path, and a coordinator and a fragment
// disagreeing about them is a bug someone has to read a payload to diagnose.
// The one thing it cannot represent is NaN, which costs nothing here —
// PageRank treats a NaN knob as unset anyway (see damping and tolerance), so
// there is no legitimate configuration this refuses.
func EncodeParams(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("server: encoding algorithm params: %w", err)
	}
	return b, nil
}

// DecodeParams refuses malformed input rather than leaving the target at its
// defaults. A run that silently used d=0.85 when the caller asked for 0.95
// converges to a different fixpoint and reports success.
func DecodeParams(b []byte, v any) error {
	if len(b) == 0 {
		return nil // no params is legitimate: WCC and MaxID take none
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("server: decoding algorithm params: %w", err)
	}
	return nil
}

// PageRankParams and BFSParams are the wire forms of the two algorithms that
// take configuration.
type PageRankParams struct {
	Damping   float64 `json:"damping"`
	Tolerance float64 `json:"tolerance"`
}

type BFSParams struct {
	Source uint64 `json:"source"`
}

// buildFor is the ONE place the type parameters are bound. Each registration
// instantiates it with its own S and A, and every caller above this line is
// non-generic — which is what lets a node be told to run an algorithm by name.
func buildFor[S cmp.Ordered, A any](alg pie.Algorithm[S, A], sc pie.Codec[S], ac pie.Codec[A]) Build {
	return func(cfg RunConfig) (Runner, error) {
		var ex pie.Exchange[S]
		var bar pie.Barrier[A]
		// gate opens the exchange's own delivery gate. InProc has one (its
		// Recv blocks until it opens); GRPCExchange does not, because a
		// delivered batch is already in the receiver's inbox.
		var gate func(uint64)

		if cfg.Local {
			if len(cfg.All) != 1 {
				return nil, fmt.Errorf("server: a local run needs exactly one fragment, got %d", len(cfg.All))
			}
			x := pie.NewInProc[S](cfg.All)
			ex, gate = x.For(cfg.Self), x.Release
			bar = pie.NewInProcBarrier[A](cfg.All)
		} else {
			ex = NewGRPCExchange[S](cfg.RunID, cfg.Self, cfg.Place, cfg.Dial, cfg.LocalServer, sc)
			bar = NewGRPCBarrier[A](cfg.RunID, cfg.Coordinator, ac)
		}

		loop := pie.NewFragmentLoop[S, A](alg, cfg.Frag, ex, bar,
			pie.Options{MaxSupersteps: cfg.MaxSupersteps}, gate)
		return &loopRunner[S, A]{loop: loop, codec: sc}, nil
	}
}

// loopRunner erases a FragmentLoop's value type, encoding its answer on the
// way out so nothing above it needs to know S.
type loopRunner[S cmp.Ordered, A any] struct {
	loop  *pie.FragmentLoop[S, A]
	codec pie.Codec[S]
}

func (r *loopRunner[S, A]) Run(ctx context.Context) error { return r.loop.Run(ctx) }
func (r *loopRunner[S, A]) Messages() int                 { return r.loop.Messages() }
func (r *loopRunner[S, A]) Supersteps() uint64            { return r.loop.Supersteps() }

// TopK returns the fragment's best k values, ascending by vertex.
//
// Ranking here rather than in the Collect handler is what keeps the wire
// ignorant of S: this is the only place that knows the value type at all.
// S is constrained to cmp.Ordered for exactly this — every algorithm in the
// registry has an ordered value (float64 or uint64), and one that did not
// could not be ranked, so the constraint fails at compile time rather than
// leaving a TopK that silently returned an arbitrary k.
//
// Ties break by vertex id, so two runs over the same data return the same k
// rather than an arbitrary k of the tied set.
func (r *loopRunner[S, A]) TopK(k int, desc bool) ([]uint64, [][]byte) {
	vals := r.loop.Values()
	if k <= 0 || k >= len(vals) {
		return r.Values()
	}
	verts := make([]uint64, 0, len(vals))
	for v := range vals {
		verts = append(verts, v)
	}
	slices.SortFunc(verts, func(a, b uint64) int {
		c := cmp.Compare(vals[a], vals[b])
		if desc {
			c = -c
		}
		if c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	verts = verts[:k]
	// Back into vertex order, matching Values: the coordinator merges
	// several fragments' answers and an order that depended on an internal
	// ranking pass would make the merge's output depend on it too.
	slices.Sort(verts)
	out := make([][]byte, len(verts))
	for i, v := range verts {
		out[i] = r.codec.Encode(vals[v])
	}
	return verts, out
}

// Values returns the fragment's answer in ASCENDING vertex order.
//
// Sorted because Go randomises map iteration and this is what crosses the
// wire: an unsorted answer makes the same run produce a different byte
// sequence every time, which turns any equivalence or golden comparison
// downstream into a coin flip.
func (r *loopRunner[S, A]) Values() ([]uint64, [][]byte) {
	vals := r.loop.Values()
	verts := make([]uint64, 0, len(vals))
	for v := range vals {
		verts = append(verts, v)
	}
	slices.Sort(verts)
	out := make([][]byte, len(verts))
	for i, v := range verts {
		out[i] = r.codec.Encode(vals[v])
	}
	return verts, out
}

func init() {
	// Version 1 of each. Bump a version on ANY change that moves the answer:
	// a mixed cluster running two implementations of one name is the failure
	// this key exists to make impossible, and it is silent by nature.
	Register("triegraph.pagerank", 1, buildPageRank)
	Register("triegraph.bfs", 1, buildBFS)
	Register("triegraph.wcc", 1,
		buildFor[uint64, struct{}](algo.WCC{}, pie.Uint64Codec{}, pie.UnitCodec{}))
	Register("triegraph.maxid", 1,
		buildFor[uint64, struct{}](pie.MaxID{}, pie.Uint64Codec{}, pie.UnitCodec{}))
}

func buildPageRank(cfg RunConfig) (Runner, error) {
	var p PageRankParams
	if err := DecodeParams(cfg.Params, &p); err != nil {
		return nil, err
	}
	// Zero means "unset" and PageRank applies its own documented defaults, so
	// an empty params payload is a legitimate request for d=0.85, tol=1e-6
	// rather than a degenerate run.
	return buildFor[float64, algo.PRAgg](
		algo.PageRank{Damping: p.Damping, Tolerance: p.Tolerance},
		pie.Float64Codec{}, algo.PRAggCodec{})(cfg)
}

func buildBFS(cfg RunConfig) (Runner, error) {
	var p BFSParams
	if err := DecodeParams(cfg.Params, &p); err != nil {
		return nil, err
	}
	return buildFor[uint64, struct{}](
		algo.BFS{Source: p.Source}, pie.Uint64Codec{}, pie.UnitCodec{})(cfg)
}
