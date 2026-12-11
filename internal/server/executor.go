// Package server wires the parser, planner, store and Bolt protocol into a
// runnable single-node query engine (spec §3.1, plan §9.3).
package server

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"triegraph/internal/bolt"
	"triegraph/internal/catalog"
	"triegraph/internal/cypher"
	"triegraph/internal/exec"
	"triegraph/internal/index"
	"triegraph/internal/kv"
	"triegraph/internal/plan"
)

// DefaultPlanCacheSize bounds the plan cache. It is a hard bound, not a
// hint: the Bolt port accepts arbitrary Cypher, so an unbounded cache is a
// memory leak that any client can drive.
const DefaultPlanCacheSize = 512

// Options configures a Node.
type Options struct {
	Dir      string
	PID      uint32
	InMemory bool
	// Managed opens the store in Badger's managed mode, where a write
	// carries an explicit commit timestamp and a read can name one.
	Managed       bool
	PlanCacheSize int
}

// Node is a single-partition query engine: a store, a catalog and a plan
// cache. M1 is single-node; distribution lands in M2.
type Node struct {
	store *kv.Store
	cat   *catalog.KV
	pid   uint32

	mu    sync.Mutex
	cache map[string]*list.Element // canonical query text -> LRU entry
	lru   *list.List
	cap   int

	// ownsStore is set by Open and not by Attach: only a node that opened
	// the store closes it. See Attach.
	ownsStore bool

	// pins holds the timestamp of every open transaction and query, by an
	// arbitrary id. See pin.
	pinMu  sync.Mutex
	pins   map[uint64]uint64
	pinSeq uint64

	snapMu   sync.RWMutex
	snapshot *index.Ring // Tier-1 immutable snapshot
	// snapshotTS is the read timestamp the current snapshot was built at;
	// 0 means latest, which is all an unmanaged store has.
	snapshotTS uint64
	delta      *index.Ring         // Tier-0 delta run (reserved for M2)
	dirty      map[uint64]struct{} // vertices written since the snapshot
	// rebuilding is true between a rebuild clearing the dirty set and that
	// rebuild publishing its Ring. See tracksDirt.
	rebuilding bool
	// walks is the pre-sampled walk table for the CURRENT snapshot, or nil.
	// Nil is a first-class state, not a failure: it means every walk goes
	// live, which is what a query gets between a snapshot being published and
	// its table finishing, and what it gets forever if the build fails.
	// walks holds one table per edge type present in the snapshot. A walk
	// table covers a single edge type, matching the Ring run it samples from.
	walks     map[uint16]*index.WalkTable
	walkEpoch uint64
	// walkDone is closed when the in-flight table build finishes. It exists
	// so Close can wait for a build rather than racing it into a closed node,
	// and so a test can observe a build that is deliberately asynchronous.
	walkDone chan struct{}
	// walkErr is the last build failure, kept for diagnosis only. Nothing
	// reads it to decide behaviour: a failed build degrades to
	// correct-and-slower, and the absent table is what the read path sees.
	walkErr error
	// walkBuild overrides how a table is built. Nil means the real build;
	// a test replaces it to exercise the degrade path, which is otherwise
	// unreachable and would be a fallback no test ever runs.
	walkBuild func(*index.Ring, uint64) (map[uint16]*index.WalkTable, error)
	closed    bool
}

// cacheEntry is one plan-cache row. The canonical query text is stored, not
// just its hash: Normalize's key is a 64-bit FNV of the canonical form, and
// trusting a bare hash means a collision silently runs someone else's plan.
type cacheEntry struct {
	canon string
	node  plan.Node
	// misses are the names the plan was built on the absence of. Ids
	// never change meaning, so a plan built on names that all existed is
	// good forever; one built while a name was missing (a label, the
	// external-id property that decides a seek) is good only while it
	// stays missing.
	misses []catalog.Miss
}

// Open opens the store and catalog for a partition.
func Open(opts Options) (*Node, error) {
	s, err := kv.Open(kv.Options{Dir: opts.Dir, InMemory: opts.InMemory, Managed: opts.Managed})
	if err != nil {
		return nil, err
	}
	n, err := Attach(s, opts.PID, opts.PlanCacheSize)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	n.ownsStore = true
	return n, nil
}

// Attach builds a query node over a store somebody else owns.
//
// The distributed engine needs this: a cluster.Node already holds the data
// store for every partition it serves, and opening a second Badger instance
// on the same directory would fail outright. Close on a node built this way
// releases the snapshot and walk tables but leaves the store to its owner.
func Attach(s *kv.Store, pid uint32, planCacheSize int) (*Node, error) {
	cat, err := catalog.Open(s, pid)
	if err != nil {
		return nil, err
	}
	size := planCacheSize
	if size <= 0 {
		size = DefaultPlanCacheSize
	}
	n := &Node{
		store: s, cat: cat, pid: pid,
		cache: map[string]*list.Element{},
		lru:   list.New(),
		cap:   size,
		dirty: map[uint64]struct{}{},
		pins:  map[uint64]uint64{},
	}
	return n, nil
}

func (n *Node) Close() error {
	// Wait for an in-flight walk-table build before tearing anything down:
	// it holds pins on the snapshot arena and would otherwise publish a table
	// into a node that has already released everything.
	n.snapMu.Lock()
	n.closed = true
	done := n.walkDone
	n.snapMu.Unlock()
	if done != nil {
		<-done
	}

	n.snapMu.Lock()
	for _, t := range n.walks {
		t.Close()
	}
	n.walks = nil
	if n.snapshot != nil {
		n.snapshot.Close()
		n.snapshot = nil
	}
	if n.delta != nil {
		n.delta.Close()
		n.delta = nil
	}
	n.snapMu.Unlock()
	if !n.ownsStore {
		return nil
	}
	return n.store.Close()
}

// pin takes the store's current timestamp and holds the discard point at
// or below it until release, which then moves the point up to the oldest
// timestamp still pinned -- or, with none, to the newest commit. That is
// what lets compaction reclaim old versions on a single node. There is no
// expiry: a transaction or query holds its snapshot until it ends.
//
// Only a node with a managed store of its own does this. Over a cluster's
// store (Attach) the timestamp is 0, latest, and Distributed owns the
// discard point.
func (n *Node) pin() (ts uint64, release func()) {
	if !n.ownsStore || !n.store.Managed() {
		return 0, func() {}
	}
	// One step with respect to a release: it sees this pin, or sets a
	// point this timestamp is not below.
	n.pinMu.Lock()
	defer n.pinMu.Unlock()
	ts = n.store.LastCommit()
	n.pinSeq++
	id := n.pinSeq
	n.pins[id] = ts
	return ts, sync.OnceFunc(func() {
		n.pinMu.Lock()
		defer n.pinMu.Unlock()
		delete(n.pins, id)
		target := n.store.LastCommit()
		for _, ts := range n.pins {
			target = min(target, ts)
		}
		n.store.SetDiscardBelow(target)
	})
}

// Store exposes the underlying store for read-only use.
func (n *Node) Store() *kv.Store { return n.store }

// Catalog exposes the catalog to the LDBC loader.
func (n *Node) Catalog() *catalog.KV { return n.cat }

// PID reports the partition this node serves.
func (n *Node) PID() uint32 { return n.pid }

// VertexCount scans the vertex-stub tag and counts entries -- the same
// scan storeFragment.Vertices uses to enumerate a partition's vertices
// (see fragment.go).
func (n *Node) VertexCount() (uint64, error) {
	var count uint64
	err := n.store.ViewAt(0, func(x *kv.Txn) error {
		prefix := kv.PartitionTagPrefix(n.pid, kv.TagVertexStub)
		return x.ScanPrefix(prefix, func(k, _ []byte) error {
			if _, ok := kv.OwnerVID(k); ok {
				count++
			}
			return nil
		})
	})
	return count, err
}

// OpenSampler builds a neighbour sampler over this node's current index
// stack, plus the edge count FORA's r_max wants.
//
// etypes empty means every type the node carries. maxPinnedRuns <= 0 takes
// the sampler's default.
//
// The returned sampler owns the KV cursor source: Close releases it along
// with the sampler's pins, so a caller has one thing to defer rather than
// two.
//
// The edge count is the snapshot's OutEdges only for a WHOLE-GRAPH run --
// the deduplicated count Equation 10 wants. Every other case reads the
// per-type counters instead:
//
//   - No snapshot: there is no deduplicated count available at all.
//   - A non-empty etypes: OutEdges counts EVERY edge type in the snapshot,
//     not the requested subset, so using it on a typed run hands FORA an m
//     larger than the graph the sampler will actually walk. r_max comes out
//     too small and the push over-runs, on exactly the typed path Decision 2
//     exists to make cheap. Restricting the per-type counters to the
//     requested types keeps m and the sampler's view of the graph talking
//     about the same edges.
//
// A per-type count is RAW: the counter is bumped once per new (src, etype,
// dst, seq) adjacency row -- parallel edges count separately, and it has no
// decrement path. That is acceptable because m feeds a cost knob, not the
// epsilon/p_f guarantee, but it must not be reported as deduplicated, so
// the two raw cases carry their own labels. Which source was used is
// stashed on the returned sampler at the same moment it is decided (see
// RingSampler.EdgeCountSource) rather than left for a caller to re-derive
// against a snapshot pointer that may have moved on.
func (n *Node) OpenSampler(etypes []uint16, maxPinnedRuns int) (*RingSampler, uint64, error) {
	n.snapMu.RLock()
	snap, delta := n.snapshot, n.delta
	dirty := n.dirtySnapshot()
	// Captured under the same read as the snapshot and the dirty set, so the
	// table and the verdict on whether it still describes the partition
	// cannot come from two different moments.
	tables, drifted := n.walks, len(n.dirty) > 0
	n.snapMu.RUnlock()

	var m uint64
	var mSource string
	if len(etypes) == 0 {
		// ForEachEdgeTypeCount gives both the type list the cursor source
		// needs AND the raw edge total, in one pass -- no separate
		// enumeration call needed. The total is summed only when it will be
		// used: with a snapshot loaded, m comes from OutEdges and the sum
		// would be built and thrown away.
		var all []uint16
		err := n.store.ViewAt(0, func(x *kv.Txn) error {
			return x.ForEachEdgeTypeCount(n.pid, func(etype uint16, cnt uint64) error {
				all = append(all, etype)
				if snap == nil {
					m += cnt
				}
				return nil
			})
		})
		if err != nil {
			return nil, 0, err
		}
		etypes = all
		mSource = "raw per-type counters (not deduplicated)"
		if snap != nil {
			m = uint64(snap.OutEdges())
			mSource = "snapshot (deduplicated)"
			// The counters are per-partition singletons that a split does
			// not move, so a partition born of one has none and would
			// see no edge types at all -- an edgeless graph. The snapshot
			// knows which types it holds; the union covers both what the
			// Ring has and what the counters say has been written since.
			for _, et := range snap.OutEtypes() {
				if !slices.Contains(all, et) {
					all = append(all, et)
				}
			}
			slices.Sort(all)
			etypes = all
		}
	} else {
		total, err := n.rawEdgeCount(etypes)
		if err != nil {
			return nil, 0, err
		}
		m = total
		mSource = "raw per-type counters for the requested types (not deduplicated)"
	}

	kvSrc := exec.NewKVCursorSource(n.store, 0, n.pid, etypes)
	var src exec.CursorSource = kvSrc
	if snap != nil {
		src = exec.NewTieredCursorSource(snap, delta, kvSrc, etypes,
			func(vid uint64) bool { _, ok := dirty[vid]; return ok })
	}

	s := NewRingSampler(src, maxPinnedRuns)
	s.etypes = etypes
	s.AddCloser(kvSrc.Close)
	s.setEdgeCountSource(mSource)
	// A walk table covers ONE edge type, matching the Ring run it was sampled
	// from, so a sampler spanning several of them gets none: a walk that may
	// cross types cannot be answered by a table that followed only one, and
	// the miss path is already the correct answer.
	if len(etypes) == 1 {
		s.setWalkTable(tables[etypes[0]], drifted)
	}
	return s, m, nil
}

// edgeTypes lists the edge types this node's partition holds, ascending.
//
// From the partition's own counters rather than the catalog: a type the
// catalog knows about but this partition has no edges for costs an empty
// cursor per vertex, and a type the catalog has forgotten would be missed
// entirely. Ascending so a run is reproducible — the cursor source merges in
// the order it is given.
//
// A nil result is NOT "every type" anywhere it is used: exec.NewKVCursorSource
// given nil yields nothing, so a fragment built from it would see an edgeless
// graph and converge in one superstep to a plausible wrong answer.
func (n *Node) edgeTypes() ([]uint16, error) {
	var out []uint16
	err := n.store.ViewAt(0, func(x *kv.Txn) error {
		return x.ForEachEdgeTypeCount(n.pid, func(etype uint16, _ uint64) error {
			out = append(out, etype)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(out)
	return out, nil
}

// rawEdgeCount sums the per-type EdgeTypeCount counters for the given
// types. Used whenever the caller supplies an explicit non-empty etypes,
// snapshot or not -- the empty-etypes path above gets both the type list
// and its own sum from one ForEachEdgeTypeCount pass.
func (n *Node) rawEdgeCount(etypes []uint16) (uint64, error) {
	var total uint64
	err := n.store.ViewAt(0, func(x *kv.Txn) error {
		for _, et := range etypes {
			c, err := x.EdgeTypeCount(n.pid, et)
			if err != nil {
				return err
			}
			total += c
		}
		return nil
	})
	return total, err
}

// plan parses and plans a query, reusing a cached plan when one matches.
//
// The cache key is the query's canonical form with literals stripped, and
// Normalize hands back the literals it stripped as $np parameters. Both
// halves have to be used together: caching on the stripped form while
// planning the ORIGINAL statement bakes the first caller's literals into
// the plan, and every later caller with the same query shape silently gets
// the first caller's answers.
func (n *Node) plan(query string) (plan.Node, map[string]any, error) {
	return n.planWith(query, n.localStats)
}

// localStats reads the counters of the ONE partition this node serves.
//
// Correct for a single-node store, which owns the whole keyspace. A cluster
// must not use it: the counters kv writes are per partition, so planning a
// distributed query from these picks anchors and expansion directions from a
// fraction of the graph. server.Distributed supplies a summed set instead.
func (n *Node) localStats() (plan.Stats, error) {
	var stats plan.Stats
	err := n.store.ViewAt(0, func(x *kv.Txn) error {
		var e error
		stats, e = plan.NewKVStats(x, n.pid)
		return e
	})
	return stats, err
}

// planWith is plan with the statistics supplied by the caller.
//
// The provider is called only on a cache MISS, which is what keeps a
// cluster-wide statistics fan-out off the hot path: a repeated query shape
// reuses the plan and asks nobody anything.
func (n *Node) planWith(query string, statsOf func() (plan.Stats, error)) (plan.Node, map[string]any, error) {
	st, err := cypher.Parse(query)
	if err != nil {
		return nil, nil, err
	}
	_, canon, params := cypher.NormalizeCanonical(st)

	n.mu.Lock()
	if el, ok := n.cache[canon]; ok {
		n.lru.MoveToFront(el)
		e := el.Value.(*cacheEntry)
		n.mu.Unlock()
		// Checked outside n.mu: a check can reach the registry.
		if len(e.misses) == 0 || !n.cat.AnyResolves(e.misses) {
			return e.node, params, nil
		}
		n.mu.Lock()
		if cur, ok := n.cache[canon]; ok && cur == el {
			n.lru.Remove(el)
			delete(n.cache, canon)
		}
		n.mu.Unlock()
	} else {
		n.mu.Unlock()
	}

	stats, err := statsOf()
	if err != nil {
		return nil, nil, err
	}
	// Plan the NORMALIZED statement, whose literals are now $np parameters,
	// so the cached plan is literal-free and reusable.
	// Through a Reader: a name the registry could not be asked about
	// would otherwise plan as absent -- a property reading null, a label
	// matching nothing -- and the plan would be cached that way.
	rd := n.cat.Reader()
	lp, err := plan.Build(st, rd, stats)
	if rerr := rd.Err(); rerr != nil {
		return nil, nil, rerr
	}
	if err != nil {
		return nil, nil, err
	}

	entry := &cacheEntry{canon: canon, node: lp, misses: rd.Misses()}
	n.mu.Lock()
	if el, ok := n.cache[canon]; ok {
		// Lost the race; keep one entry, and make it this one. The
		// winner's plan may rest on a name that has appeared since (a
		// miss the hit path would replan for), while this plan was built
		// against the catalog as it is now. Serving our own plan and
		// replacing the entry needs no registry check under n.mu.
		n.lru.MoveToFront(el)
		el.Value = entry
		n.mu.Unlock()
		return lp, params, nil
	}
	el := n.lru.PushFront(entry)
	n.cache[canon] = el
	for n.lru.Len() > n.cap {
		back := n.lru.Back()
		n.lru.Remove(back)
		delete(n.cache, back.Value.(*cacheEntry).canon)
	}
	n.mu.Unlock()
	return lp, params, nil
}

// Run parses, plans and executes a query, returning a streaming Result.
func (n *Node) Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error) {
	lp, lit, err := n.plan(query)
	if err != nil {
		return nil, err
	}
	// Caller parameters win over the literals Normalize lifted out; the two
	// namespaces are disjoint ($np... is generated), so this is a merge, not
	// an override.
	merged := make(map[string]any, len(lit)+len(params))
	for k, v := range lit {
		merged[k] = v
	}
	for k, v := range params {
		merged[k] = v
	}
	return n.open(ctx, lp, merged)
}

// Explain parses and plans a query, returning the EXPLAIN rendering without
// executing it.
func (n *Node) Explain(query string) (string, error) {
	lp, _, err := n.plan(query)
	if err != nil {
		return "", err
	}
	return plan.Explain(lp), nil
}

// open starts a read transaction that lives as long as the Result (Badger
// transactions are not goroutine-safe, so the result is single-consumer,
// which matches Bolt's one-PULL-at-a-time model), builds a cursor source,
// compiles, and adapts the operator to bolt.Result.
func (n *Node) open(ctx context.Context, lp plan.Node, params map[string]any) (bolt.Result, error) {
	_, release := n.pin()
	cols := plan.Columns(lp)
	etypes := planEdgeTypes(lp)
	kvSrc := exec.NewKVCursorSource(n.store, 0, n.pid, etypes)

	n.snapMu.RLock()
	snap, delta := n.snapshot, n.delta
	dirty := n.dirtySnapshot()
	n.snapMu.RUnlock()

	var src exec.CursorSource = kvSrc
	if snap != nil {
		src = exec.NewTieredCursorSource(snap, delta, kvSrc, etypes,
			func(vid uint64) bool { _, ok := dirty[vid]; return ok })
	}
	txn, err := n.store.NewReadTxn(0)
	if err != nil {
		kvSrc.Close()
		release()
		return nil, err
	}
	rd := n.cat.Reader()
	op, err := plan.Compile(lp, plan.Env{
		Cursors: src,
		Props:   exec.NewKVPropertySource(txn, n.pid),
		Labels:  exec.NewKVLabelSource(txn, n.pid),
		Txn:     txn, PID: n.pid, Params: params, Cat: rd,
		// dist is nil: a single-node server runs a CALL in-process over its
		// one partition. Same algorithms, same superstep loop — only the
		// fragments' location differs.
		Procedures: NewProcedureRunner(n, nil),
	})
	if rerr := rd.Err(); rerr != nil {
		err = rerr // see planWith: compiling on "unknown" is a wrong answer
	}
	if err != nil {
		txn.Discard()
		kvSrc.Close()
		release()
		return nil, err
	}
	return &opResult{op: op, src: kvSrc, txn: txn, cols: cols, ctx: ctx, release: release,
		rel: relationshipOf(exec.NewKVPropertySource(txn, n.pid), rd)}, nil
}

// relationshipOf renders a bound relationship for Bolt: its type name
// from the catalog, its properties from its own adjacency row.
func relationshipOf(ps interface {
	EdgeProps(exec.EdgeRef) (map[uint16]exec.Value, error)
}, cat catalog.Catalog) func(exec.EdgeRef) (bolt.Relationship, error) {
	return func(e exec.EdgeRef) (bolt.Relationship, error) {
		props, err := ps.EdgeProps(e)
		if err != nil {
			return bolt.Relationship{}, err
		}
		out := make(map[string]any, len(props))
		for id, v := range props {
			out[cat.PropName(id)] = bolt.ValueOf(v)
		}
		return bolt.Relationship{
			ID: bolt.RelationshipID(e), StartID: int64(e.Src), EndID: int64(e.Dst),
			Type: cat.EdgeTypeName(e.EType), Props: out,
		}, nil
	}
}

// dirtySnapshot copies the dirty set. Callers must hold snapMu.
func (n *Node) dirtySnapshot() map[uint64]struct{} {
	out := make(map[uint64]struct{}, len(n.dirty))
	for v := range n.dirty {
		out[v] = struct{}{}
	}
	return out
}

// opResult adapts an exec.Operator to bolt.Result.
type opResult struct {
	op exec.Operator
	// src is whatever cursor source the query was compiled against —
	// KVCursorSource on a single node, a routed one across a cluster. Only
	// Close is needed here, and keeping the field that narrow is what lets
	// the distributed path reuse this adapter unchanged.
	src  interface{ Close() }
	txn  *kv.Txn
	cols []string
	ctx  context.Context
	row  []any
	err  error
	done bool
	// release unpins this query's read timestamp, letting the store
	// reclaim versions below it. It runs on Close, not when the query was
	// planned: rows are pulled lazily, so an earlier release would let
	// the versions this result is still reading be discarded.
	release func()
	// rel renders a relationship cell; nil leaves it to bolt.ValueOf,
	// which knows the edge's identity but not its type name or properties.
	rel func(exec.EdgeRef) (bolt.Relationship, error)
	// verify, when set, runs once after the last row: a check that what
	// was read is still right, whose failure becomes the result's error.
	// Distributed.Run sets it on an unmanaged store, which has no snapshot
	// to pin the topology to (see checkDirectory).
	verify func() error
	// live, when set, is checked per row: why no more may be read.
	live func() error
	// writes is set when the statement writes; see finishWrites.
	writes bool
	// ahead holds rows read before they were asked for, and drained says
	// there are no others.
	ahead   [][]any
	drained bool
}

// finishWrites runs a transaction's earlier statements that write to their
// end, keeping the rows nobody has pulled yet: the statement about to run
// must see all their writes, however far the client has read. One that
// only reads stays where it is.
func finishWrites(results []*opResult) error {
	for _, r := range results {
		if !r.writes || r.done || r.drained {
			continue
		}
		for r.advance() {
			r.ahead = append(r.ahead, r.row)
		}
		r.drained = true
		if err := r.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (r *opResult) Columns() []string { return r.cols }

func (r *opResult) Next() bool {
	if len(r.ahead) > 0 {
		r.row, r.ahead = r.ahead[0], r.ahead[1:]
		return true
	}
	return !r.drained && r.advance()
}

// advance reads the next row of the statement.
func (r *opResult) advance() bool {
	if r.err != nil {
		return false
	}
	// Cancellation is checked per row: a query over a large label scan can
	// run for a long time, and the client may be gone.
	if err := r.ctx.Err(); err != nil {
		r.err = err
		return false
	}
	if r.live != nil {
		if err := r.live(); err != nil {
			r.err = err
			return false
		}
	}
	if !r.op.Next() {
		if r.verify != nil && r.op.Err() == nil {
			r.err = r.verify()
		}
		r.verify = nil
		return false
	}
	row := r.op.Row()
	out := make([]any, len(r.cols))
	for i, c := range r.cols {
		if e, ok := row[c].AsEdge(); ok && r.rel != nil {
			rel, err := r.rel(e)
			if err != nil {
				r.err = err
				return false
			}
			out[i] = rel
			continue
		}
		out[i] = bolt.ValueOf(row[c])
	}
	r.row = out
	return true
}

func (r *opResult) Row() []any { return r.row }

func (r *opResult) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.op.Err()
}

func (r *opResult) Close() {
	if r.done {
		return
	}
	r.done = true
	r.op.Close()
	r.src.Close()
	if r.txn != nil { // nil: a transaction's result, whose read txn is the transaction's
		r.txn.Discard()
	}
	r.closeRelease()
}

// closeRelease unpins this query's read timestamp. Separate from Close so
// a test can assert the pin's lifetime without standing up an operator.
func (r *opResult) closeRelease() {
	if r.release != nil {
		r.release()
	}
}

// planEdgeTypes collects every edge type the plan touches, so the cursor
// source can restrict its scans to them.
func planEdgeTypes(n plan.Node) []uint16 {
	var out []uint16
	seen := map[uint16]bool{}
	add := func(ets []uint16) {
		for _, et := range ets {
			if !seen[et] {
				seen[et] = true
				out = append(out, et)
			}
		}
	}
	var walk func(plan.Node)
	walk = func(x plan.Node) {
		if x == nil {
			return
		}
		switch t := x.(type) {
		case *plan.ExpandOp:
			add(t.Types)
		case *plan.Intersect:
			for _, leg := range t.Via {
				add(leg.Types)
			}
		}
		for _, c := range plan.Children(x) {
			walk(c)
		}
	}
	walk(n)
	return out
}

// Write runs fn in one write transaction and records which vertices it
// touched, so the Tier-1 snapshot knows which vertices it can still answer
// for. Every write to this node must go through here — a write that skips
// it leaves the snapshot claiming to be complete for a vertex it is not.
func (n *Node) Write(fn func(*kv.Txn) error) error {
	var touched []uint64
	record := func(x *kv.Txn) error {
		if err := fn(x); err != nil {
			return err
		}
		touched = append(touched, x.Touched()...)
		return nil
	}
	if err := n.write(record); err != nil {
		return err
	}
	n.markDirty(touched)
	return nil
}

// write runs one write transaction on either kind of store. This node
// is a single partition with nothing to order against, which is exactly
// the case kv.Store.UpdateAuto's local counter is sound for.
func (n *Node) write(fn func(*kv.Txn) error) error { return n.store.UpdateAuto(fn) }

func (n *Node) markDirty(vids []uint64) {
	if len(vids) == 0 {
		return
	}
	n.snapMu.Lock()
	if n.tracksDirt() {
		for _, v := range vids {
			n.dirty[v] = struct{}{}
		}
	}
	n.snapMu.Unlock()
}

// tracksDirt reports whether a write needs recording. Callers must hold
// snapMu.
//
// Dirt is only ever consulted through the Tier-1 snapshot (see open), so
// with no snapshot published there is nothing for a vertex to be dirty
// against: every read already falls through to Badger. Recording it
// anyway costs a map entry per vertex written, which during a bulk load
// into a fresh node is a map entry per vertex in the graph -- about fifty
// bytes each, and one of the two things that ran a scale-10 load out of
// memory.
//
// The exception is a rebuild in flight. RebuildSnapshot clears the dirty
// set before it scans and publishes its Ring afterwards, so a write that
// lands in between may be missing from the Ring and must re-mark itself;
// skipping it there would publish a snapshot claiming to answer for a
// vertex it never saw.
func (n *Node) tracksDirt() bool { return n.snapshot != nil || n.rebuilding }

// ErrDuplicateExternalID is returned when a write would give two vertices
// of the same label the same external id.
var ErrDuplicateExternalID = errors.New("server: duplicate external id")

// Writer is the ingest seam used by Seed and the LDBC loader.
type Writer interface {
	Vertex(label string, props map[string]any) (uint64, error)
	VertexValue(label string, props map[string]exec.Value) (uint64, error)
	Edge(src uint64, etype string, dst uint64) error
}

// Seed runs fn inside a single write transaction, committing on success.
func (n *Node) Seed(fn func(Writer) error) error {
	return n.Write(func(x *kv.Txn) error {
		return fn(&writer{txn: x, cat: n.cat, pid: n.pid})
	})
}

type writer struct {
	txn *kv.Txn
	cat *catalog.KV
	pid uint32
}

func (w *writer) Vertex(label string, props map[string]any) (uint64, error) {
	typed := make(map[string]exec.Value, len(props))
	for k, v := range props {
		typed[k] = anyValue(v)
	}
	return w.VertexValue(label, typed)
}

func (w *writer) VertexValue(label string, props map[string]exec.Value) (uint64, error) {
	lid, err := w.cat.EnsureLabel(label)
	if err != nil {
		return 0, err
	}
	vid, err := w.txn.NextVertexID(w.pid)
	if err != nil {
		return 0, err
	}
	if err := w.txn.CreateVertex(w.pid, vid, []uint16{lid}); err != nil {
		return 0, err
	}

	// A vertex carrying an external id must also appear in the ext-id
	// dictionary, because the planner turns `WHERE v.id = k` into a lookup
	// there rather than a label scan. Without this the vertex is visible
	// to a scan and invisible to a seeded query -- the same question
	// answered differently depending on the plan.
	//
	// The duplicate is refused rather than overwritten for the same
	// reason: the dictionary holds one vid per (label, external id), so a
	// second vertex claiming an id would make the seek return one of two
	// matches while a scan returns both. An external id that is not unique
	// is not an id. The key is (label, id), so the same number under a
	// different label is a different entity and is fine.
	if ext, ok := props[catalog.ExternalIDProp]; ok {
		if extID, isInt := ext.AsInt(); isInt {
			switch _, taken, err := w.txn.LookupExtID(w.pid, lid, uint64(extID)); {
			case err != nil:
				return 0, err
			case taken:
				return 0, fmt.Errorf(
					"server: external id %d is already used by another %s: %w",
					extID, label, ErrDuplicateExternalID)
			}
			if err := w.txn.PutExtID(w.pid, lid, uint64(extID), vid); err != nil {
				return 0, err
			}
		}
	}

	for name, val := range props {
		pid, err := w.cat.EnsureProp(name)
		if err != nil {
			return 0, err
		}
		if err := w.txn.Set(kv.VertexPropKey(w.pid, vid, pid), exec.EncodeValue(val)); err != nil {
			return 0, err
		}
	}
	return vid, nil
}

func (w *writer) Edge(src uint64, etype string, dst uint64) error {
	eid, err := w.cat.EnsureEdgeType(etype)
	if err != nil {
		return err
	}
	if err := w.txn.SetEdgeOut(w.pid, src, eid, dst, 0, nil); err != nil {
		return err
	}
	return w.txn.SetEdgeIn(w.pid, dst, eid, src, 0)
}

func anyValue(a any) exec.Value {
	switch t := a.(type) {
	case nil:
		return exec.Null()
	case exec.Value:
		return t
	case int64:
		return exec.Int(t)
	case int:
		return exec.Int(int64(t))
	case float64:
		return exec.Float(t)
	case string:
		return exec.Str(t)
	case bool:
		return exec.Bool(t)
	default:
		return exec.Null()
	}
}
