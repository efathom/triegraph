package server

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"triegraph/internal/bolt"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/plan"
	"triegraph/internal/rpc"
)

// pdLocator answers exec.Locator from a directory snapshot.
//
// A SNAPSHOT, not a live client: every expansion in one query must route
// against one view of the world. Re-reading the directory mid-query would
// let a split land between two hops and produce a result that is neither
// the before-picture nor the after-picture.
type pdLocator struct {
	dir  *pd.Directory
	self uint64
}

var _ exec.Locator = (*pdLocator)(nil)

func (l *pdLocator) Locate(vid uint64) (exec.Location, error) {
	p, err := l.dir.Route(vid)
	if err != nil {
		return exec.Location{}, err
	}
	if p.HasVoter(l.self) {
		return exec.Location{PID: p.ID, Node: l.self, Local: true}, nil
	}
	node := p.Leader
	if node == 0 || !p.HasVoter(node) {
		// PD has not learned this partition's leader yet, which is the
		// state right after every election. Any voter can serve a read, so
		// pick the lowest — deterministically, so a retry of the same query
		// asks the same node rather than fanning out differently each time.
		vs := slices.Clone(p.Voters)
		slices.Sort(vs)
		if len(vs) == 0 {
			return exec.Location{}, fmt.Errorf(
				"server: partition %d has no voters to read from", p.ID)
		}
		node = vs[0]
	}
	return exec.Location{PID: p.ID, Node: node}, nil
}

// Partitions lists every partition in the directory with the node that
// serves it, ascending by id.
//
// It skips a partition with no voters rather than failing: a directory
// entry mid-creation has none yet, and refusing to scan the whole cluster
// because one partition is half-born would make every query fail during a
// split. Such a partition holds no rows anyway.
func (l *pdLocator) Partitions() []exec.Location {
	ids := make([]uint32, 0, len(l.dir.Partitions))
	for id := range l.dir.Partitions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]exec.Location, 0, len(ids))
	for _, id := range ids {
		p := l.dir.Partitions[id]
		if len(p.Voters) == 0 {
			continue
		}
		if p.HasVoter(l.self) {
			out = append(out, exec.Location{PID: id, Node: l.self, Local: true})
			continue
		}
		node := p.Leader
		if node == 0 || !p.HasVoter(node) {
			vs := slices.Clone(p.Voters)
			slices.Sort(vs)
			node = vs[0]
		}
		out = append(out, exec.Location{PID: id, Node: node})
	}
	return out
}

// peerDialer reaches other nodes over the registry's existing connections.
type peerDialer struct{ reg *rpc.Registry }

func (d peerDialer) Expansion(node uint64) (rpc.ExpansionClient, error) {
	p, err := d.reg.Peer(node)
	if err != nil {
		return nil, err
	}
	return p.Expansion(), nil
}

// localSources hands out a KVCursorSource per hosted partition.
//
// One per partition, built lazily and remembered for the life of the query,
// because a KVCursorSource is bound to a single pid and a query can touch
// several of this node's partitions.
//
// Locked, because RoutedBatchExpander resolves a batch's partitions
// CONCURRENTLY. The per-vertex routed source calls this from one goroutine
// and the lock never contends there; the batched path fans out, and without
// the lock two partitions being resolved at once corrupt the map — which
// crashes the process rather than returning a wrong answer, but only after
// the batched path exists to trigger it.
//
// The cursor sources themselves are safe to share: each cursor opens its
// own Badger read transaction, and KVCursorSource already locks its own
// bookkeeping.
type localSources struct {
	store  *kv.Store
	hosts  func(pid uint32) bool
	etypes []uint16

	mu    sync.Mutex
	built map[uint32]*exec.KVCursorSource
}

func (l *localSources) SourceFor(pid uint32) (exec.CursorSource, bool) {
	if !l.hosts(pid) {
		return nil, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if s, ok := l.built[pid]; ok {
		return s, true
	}
	s := exec.NewKVCursorSource(l.store, 0, pid, l.etypes)
	l.built[pid] = s
	return s, true
}

// Close releases every source this query built.
func (l *localSources) Close() {
	l.mu.Lock()
	built := l.built
	l.built = map[uint32]*exec.KVCursorSource{}
	l.mu.Unlock()
	for _, s := range built {
		s.Close()
	}
}

// DistributedOptions configures the distributed query node.
type DistributedOptions struct {
	PlanCacheSize int
	// MetaCacheSize bounds the per-query vertex-metadata cache. 0 takes
	// exec.DefaultMetaCacheSize.
	MetaCacheSize int
	// Batched selects the ExpandRemote path. Off means every expansion goes
	// through the routed cursor source, which is slower and equivalent —
	// the switch exists so the two can be compared on the same data, which
	// is what the M2-7 exit gate does.
	Batched bool
}

// Distributed is a query engine over a cluster.Node.
//
// It reuses server.Node's parser, planner and plan cache verbatim; the only
// thing that differs is what Compile is handed. The catalog is read from
// this node's lowest-numbered hosted partition: labels and edge types are
// cluster-wide and every partition holds the same copy.
type Distributed struct {
	cn   *cluster.Node
	pc   *pd.Client
	base *Node
	opts DistributedOptions
}

func NewDistributed(cn *cluster.Node, pc *pd.Client, opts DistributedOptions) (*Distributed, error) {
	hosted := cn.Partitions() // sorted
	if len(hosted) == 0 {
		return nil, fmt.Errorf("server: this node hosts no partitions, so it cannot plan a query")
	}
	base, err := Attach(cn.Store(), hosted[0], opts.PlanCacheSize)
	if err != nil {
		return nil, err
	}
	return &Distributed{cn: cn, pc: pc, base: base, opts: opts}, nil
}

// Explain plans a query and renders it without executing.
func (d *Distributed) Explain(query string) (string, error) { return d.base.Explain(query) }

// Run plans a query and executes it across the cluster.
func (d *Distributed) Run(ctx context.Context, query string,
	params map[string]any) (bolt.Result, error) {
	lp, lit, err := d.base.plan(query)
	if err != nil {
		return nil, err
	}
	// Caller parameters win over the literals Normalize lifted out; the two
	// namespaces are disjoint ($np... is generated), so this is a merge.
	merged := make(map[string]any, len(lit)+len(params))
	for k, v := range lit {
		merged[k] = v
	}
	for k, v := range params {
		merged[k] = v
	}

	dir, err := d.pc.Directory(ctx)
	if err != nil {
		return nil, err
	}
	cols := plan.Columns(lp)
	etypes := planEdgeTypes(lp)
	loc := &pdLocator{dir: dir, self: d.cn.ID()}
	dial := peerDialer{reg: d.cn.Peers()}
	local := &localSources{store: d.cn.Store(), hosts: d.cn.Hosts,
		etypes: etypes, built: map[uint32]*exec.KVCursorSource{}}
	src := exec.NewRoutedCursorSource(ctx, loc, dial, local, etypes)

	txn, err := d.cn.Store().NewReadTxn(0)
	if err != nil {
		src.Close()
		local.Close()
		return nil, err
	}
	env := plan.Env{
		Cursors: src,
		// Properties and labels are read from the BASE partition only.
		// exec.KVPropertySource is bound to one pid, so a query that
		// projects a property of a remote vertex binds null. Remote
		// property fetch is a second RPC shape and is not part of M2-7 —
		// the exit gate projects vertex ids for exactly this reason.
		Props:  exec.NewKVPropertySource(txn, d.base.pid),
		Labels: exec.NewKVLabelSource(txn, d.base.pid),
		Txn:    txn, PID: d.base.pid, Params: merged, Cat: d.base.cat,
	}
	env.Scan = exec.NewRoutedScanner(ctx, loc, dial, clusterLabels{d.cn})
	if d.opts.Batched {
		env.Remote = exec.NewRoutedBatchExpander(loc, dial, local, etypes)
	}

	// Vertex metadata: labels and properties, wherever the vertex lives.
	//
	// Without this the partition-bound sources set above answer for the
	// base partition only — a remote property reads null, and a remote
	// label check reads FALSE, which does not blank a column but removes
	// the row.
	//
	// A query that reads no attributes gets none of this. There would be
	// nothing for it to do, and the allocation is pure cost on a pure
	// traversal; the partition-bound sources stay in place and are never
	// called, which keeps that a no-op rather than a second branch.
	if keys := plan.CollectMetaKeys(lp, d.base.cat); !keys.Empty() {
		fetcher := exec.NewMetaFetcher(ctx, loc, dial, clusterMeta{d.cn}, keys,
			exec.NewMetaCache(d.opts.MetaCacheSize))
		env.Props = exec.NewRoutedPropertySource(fetcher)
		env.Labels = exec.NewRoutedLabelSource(fetcher)
		env.Prefetch = fetcher
	}
	op, err := plan.Compile(lp, env)
	if err != nil {
		txn.Discard()
		src.Close()
		local.Close()
		return nil, err
	}
	return &opResult{op: op, src: bothSources{src, local}, txn: txn, cols: cols, ctx: ctx}, nil
}

// clusterLabels reads a label's vertices from a partition this node serves.
//
// It opens its own short read transaction per partition rather than reusing
// the query's: the query's transaction is bound to the base partition's
// snapshot and, more to the point, Badger transactions are not
// goroutine-safe — the scanner asks every partition concurrently.
type clusterLabels struct{ cn *cluster.Node }

func (c clusterLabels) LabelVertices(pid uint32, label uint16) ([]uint64, error) {
	var out []uint64
	err := c.cn.Read(pid, func(x *kv.Txn) error {
		vids, err := x.LabelVertices(pid, label)
		out = vids
		return err
	})
	return out, err
}

// clusterMeta reads vertex metadata from whichever partition this node
// serves. Each method opens its own short read transaction; the query's own
// transaction is bound to the base partition, and this reads several.
type clusterMeta struct{ cn *cluster.Node }

var _ exec.LocalMeta = clusterMeta{}

func (c clusterMeta) VertexExists(pid uint32, vid uint64) (bool, error) {
	return c.cn.VertexExists(pid, vid)
}
func (c clusterMeta) VertexProp(pid uint32, vid uint64, prop uint16) ([]byte, bool, error) {
	return c.cn.VertexProp(pid, vid, prop)
}
func (c clusterMeta) VertexHasLabel(pid uint32, vid uint64, label uint16) (bool, error) {
	return c.cn.VertexHasLabel(pid, vid, label)
}

// bothSources closes the routed source and the local sources it delegated
// to. The routed source only tracks the cursors it opened REMOTELY; the
// local ones belong to the per-partition KVCursorSources, and dropping
// those would leak a Badger iterator per abandoned cursor.
type bothSources struct {
	routed *exec.RoutedCursorSource
	local  *localSources
}

func (b bothSources) Close() {
	b.routed.Close()
	b.local.Close()
}
