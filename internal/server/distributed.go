package server

import (
	"context"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"triegraph/internal/bolt"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/hlc"
	"triegraph/internal/index"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/plan"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// advanceDiscard moves the store's discard timestamp up to the oldest
// read still in flight -- but never past any hosted partition's published
// closed timestamp, and always a grace window below both (see
// discardTarget). The store never moves it back.
//
// Called when a query registers rather than on a timer: that is exactly
// when the answer can have changed, and a sweeper goroutine would add a
// lifecycle to own without making it any fresher. A cluster with no
// queries running stops advancing, which is correct -- there is nothing
// to reclaim for.
func (d *Distributed) advanceDiscard() {
	if ts := discardTarget(d.safe.Min(), d.cn.Partitions(), d.cn.ClosedTS, d.grace); ts != 0 {
		d.cn.Store().SetDiscardBelow(ts)
	}
}

// discardTarget is the discard timestamp to set: the oldest read in flight,
// capped at every hosted partition's published closed timestamp. Zero means
// leave it where it is.
//
// Capped because a write can still land BELOW a fresh read timestamp: a
// direct commit lands its rows at its commitTS, minted before the reader's
// timestamp and applied after it (the reader's Settle waits for exactly
// that), and a version written under the discard may be one compaction has
// already decided against. Nothing ever lands at or below a published
// closed timestamp, so a discard at or below every one of them is safe. A
// partition whose closed timestamp cannot be read (mid-change) holds the
// discard where it is until the next query.
//
// And grace (timestamp units) below that, because the oldest read in
// flight is only this node's: a transaction coordinated on another node
// reads this node's partitions at its own start timestamp, which only its
// own node pins. Without the window, any query here moved the discard past
// a remote transaction's start, and that transaction's next read of the
// same partition failed as snapshot-too-old a second into its life. A
// remote reader older than the window still gets a transient error (it is
// retried from a new start); never a wrong answer.
func discardTarget(oldestRead uint64, pids []uint32, closed func(uint32) (uint64, error), grace uint64) uint64 {
	if oldestRead == 0 {
		return 0
	}
	target := oldestRead
	for _, pid := range pids {
		l, err := closed(pid)
		if err != nil {
			return 0
		}
		target = min(target, l)
	}
	if target <= grace {
		return 0
	}
	return target - grace
}

// RemoteReadGrace is how far below its oldest local reader a node keeps
// its discard timestamp by default, so a transaction coordinated
// elsewhere can read this node's partitions for that long after it
// starts (see discardTarget). It costs nothing but reclamation delay: the
// versions of the last minute are kept.
const RemoteReadGrace = time.Minute

// pinTTL is how long one query or transaction can pin the discard point.
const pinTTL = 30 * time.Minute

// readTS is the timestamp this query reads every partition at.
//
// On an unmanaged store there is nothing to name and this is zero, which
// every read path already understands as "latest".
//
// On a managed store it comes from PD, because a timestamp that does not
// order across partitions makes a cross-partition snapshot meaningless --
// the same requirement, and the same reasoning, as cluster.Node.commitTS.
func (d *Distributed) readTS(ctx context.Context) (uint64, error) {
	if !d.cn.Store().Managed() {
		return 0, nil
	}
	return d.pc.Timestamp(ctx)
}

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
	return l.serve(p)
}

// locatePartition names the node that serves partition pid, as Locate
// does for a vertex.
func (l *pdLocator) locatePartition(pid uint32) (exec.Location, error) {
	p, ok := l.dir.Partitions[pid]
	if !ok {
		return exec.Location{}, fmt.Errorf("server: partition %d is not in the directory", pid)
	}
	return l.serve(p)
}

// serve picks the node a read of p goes to: this one if it hosts p, else
// the leader, else the lowest voter.
func (l *pdLocator) serve(p pd.PartitionMeta) (exec.Location, error) {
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
	// readTS is the timestamp local partitions are read at, matching what
	// the remote ones are told. A traversal that read its local partition
	// at latest and its remote ones at a timestamp would be exactly as
	// inconsistent as one that read everything at latest.
	readTS uint64
	// gate settles each partition at readTS before its first read; ctx is
	// the query's, which bounds the wait.
	gate *settler
	ctx  context.Context

	mu    sync.Mutex
	built map[uint32]*exec.KVCursorSource
}

func (l *localSources) SourceFor(pid uint32) (exec.CursorSource, bool) {
	if !l.hosts(pid) {
		return nil, false
	}
	// Before the lock: a settle can wait out a transaction's lock, and the
	// other partitions' first touches must not queue behind it.
	if err := l.gate.once(l.ctx, pid); err != nil {
		return errSource{err}, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if s, ok := l.built[pid]; ok {
		return s, true
	}
	s := exec.NewKVCursorSource(l.store, l.readTS, pid, l.etypes)
	l.built[pid] = s
	return s, true
}

// errSource is a partition that could not be read: every cursor it opens
// reports why. A failed cursor, never an empty one -- an empty one is a
// valid answer and would silently drop the partition's rows.
type errSource struct{ err error }

var _ exec.TypedCursorSource = errSource{}

func (e errSource) Out(uint64) index.Cursor                { return index.NewErrCursor(e.err) }
func (e errSource) In(uint64) index.Cursor                 { return index.NewErrCursor(e.err) }
func (e errSource) OutTyped(uint64, []uint16) index.Cursor { return index.NewErrCursor(e.err) }
func (e errSource) InTyped(uint64, []uint16) index.Cursor  { return index.NewErrCursor(e.err) }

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
	// StatsTTL is how long a summed cluster-wide statistics set is reused
	// before it is gathered again. 0 takes thirty seconds.
	//
	// Gathering costs one round trip per partition, and it happens on a plan
	// cache miss — so a workload of many distinct query shapes would
	// otherwise pay the fan-out on each of them. Cardinalities move slowly
	// and the cost model is a heuristic, so a set half a minute old chooses
	// the same anchors as a fresh one.
	StatsTTL time.Duration
	// MetaCacheSize bounds the per-query vertex-metadata cache. 0 takes
	// exec.DefaultMetaCacheSize.
	MetaCacheSize int
	// RemoteReadGrace overrides the window the discard timestamp keeps
	// below this node's oldest reader (see discardTarget). 0 takes
	// RemoteReadGrace; a negative value keeps none, for a test that
	// watches the discard follow its own readers exactly.
	RemoteReadGrace time.Duration
	// Pie, when set, makes CALL available on this node: it is the run
	// service this node registered on its cluster.Node, and RunPIE needs it
	// to start the coordinator's own run.
	//
	// Passed in rather than built here, because the service must be
	// registered inside cluster.Open — before the node starts serving, since
	// grpc-go panics on a RegisterService that follows Serve — and Open runs
	// long before this. nil means CALL fails on this node with an error
	// saying so, which is a wiring problem and reads as one.
	Pie *PieService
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
// this node's lowest-numbered hosted partition. Ids are cluster-wide (PD
// allocates them), so its map is every partition's; a name only other
// partitions' rows use, which its store need not hold, it resolves
// through PD.
type Distributed struct {
	cn   *cluster.Node
	pc   *pd.Client
	base *Node
	opts DistributedOptions

	// safe tracks which read timestamps are in use, so the store can
	// reclaim superseded versions without deleting a snapshot a running
	// query is still reading. See SafePoint.
	safe *SafePoint

	// coord commits write transactions (Begin) through the direct
	// two-phase commit.
	coord *txn.DirectCoordinator

	// grace is RemoteReadGrace in timestamp units.
	grace uint64

	// statsMu guards the summed cluster statistics and when they were taken.
	statsMu sync.Mutex
	stats   plan.Stats
	statsAt time.Time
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
	if opts.StatsTTL <= 0 {
		opts.StatsTTL = 30 * time.Second
	}
	// The base catalog was opened now; a merge into (or a split out of) the
	// base partition writes names into its store. Same rule as Serving.
	cn.OnApply(func(e cluster.ApplyEvent) {
		if catalogChanged(e) && e.PID == base.PID() {
			if err := base.Catalog().Reload(); err != nil {
				log.Printf("server: reload partition %d's catalog: %v", e.PID, err)
			}
		}
	})
	grace := opts.RemoteReadGrace
	switch {
	case grace == 0:
		grace = RemoteReadGrace
	case grace < 0:
		grace = 0
	}
	// The TTL bounds how long a crashed query can pin the store. It is
	// generous because a legitimate analytics run holds its timestamp for
	// minutes, and expiring one of those early costs a retry where expiring
	// none at all costs the disk.
	safe := NewSafePoint(pinTTL)
	if opts.Pie != nil {
		opts.Pie.pinReads(safe)
	}
	return &Distributed{
		cn: cn, pc: pc, base: base, opts: opts,
		grace: uint64(grace.Milliseconds()) << hlc.LogicalBits,
		safe:  safe,
		coord: txn.NewDirectCoordinator(pc, &cluster.TxnRouter{Node: cn, PD: pc}, 0),
	}, nil
}

// RunPIE executes an analytics run across the cluster from this node.
//
// A method rather than a bare call to the package-level RunPIE so that a
// caller holding a *Distributed does not also have to hold the cluster node,
// the PD client and the run service, and keep them consistent.
func (d *Distributed) RunPIE(ctx context.Context, req PIERequest) (PIEResult, error) {
	if d.opts.Pie == nil {
		return PIEResult{}, fmt.Errorf(
			"server: this node has no PIE run service; CALL needs DistributedOptions.Pie set at startup")
	}
	return RunPIE(ctx, d.cn, d.pc, d.opts.Pie, req)
}

// Explain plans a query and renders it without executing.
//
// It plans against the same cluster-wide statistics Run does, and shares the
// same plan cache. Rendering a plan built from one partition's counters
// would describe a query the cluster does not actually run — and would then
// leave that plan in the cache for Run to reuse.
func (d *Distributed) Explain(query string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), statsGatherTimeout)
	defer cancel()
	lp, _, err := d.base.planWith(query, d.statsProvider(ctx))
	if err != nil {
		return "", err
	}
	return plan.Explain(lp), nil
}

// statsGatherTimeout bounds one cluster-wide statistics gather.
//
// Short, because statistics are a heuristic: a planner that waited on a slow
// partition would make plan quality into an availability problem. The gather
// is best-effort past this point and falls back to what it has.
const statsGatherTimeout = 5 * time.Second

// statsProvider returns the plan-time statistics hook for one query.
//
// It is a closure rather than a value because plan calls it only on a cache
// MISS — a repeated query shape must not pay a fan-out to reuse a plan it
// already has.
func (d *Distributed) statsProvider(ctx context.Context) func() (plan.Stats, error) {
	return func() (plan.Stats, error) { return d.clusterStats(ctx) }
}

// clusterStats sums every partition's counters into one view of the graph.
//
// The counters kv writes are PER PARTITION, so planning from the base
// partition's copy chose anchors and expansion directions from 1/N of the
// graph — silently, because a badly chosen anchor still returns the right
// rows, just after reading far more than it needed to. Summing is valid
// because partitions are disjoint by vertex-id range and every counter here
// is a count; the ratios the cost model wants are derived once, afterwards.
//
// Best-effort by design. A partition that cannot be reached is skipped
// rather than failing the query: statistics change which plan is chosen,
// never which rows come back, and making plan quality an availability
// dependency would be a much worse trade. If NOTHING answers, the base
// partition's own counters are used, which is exactly the old behaviour and
// still produces a working plan.
func (d *Distributed) clusterStats(ctx context.Context) (plan.Stats, error) {
	d.statsMu.Lock()
	if d.stats != nil && time.Since(d.statsAt) < d.opts.StatsTTL {
		s := d.stats
		d.statsMu.Unlock()
		return s, nil
	}
	d.statsMu.Unlock()

	dir, err := d.pc.Directory(ctx)
	if err != nil {
		return d.base.localStats()
	}
	loc := &pdLocator{dir: dir, self: d.cn.ID()}
	dial := peerDialer{reg: d.cn.Peers()}

	parts := loc.Partitions()
	var (
		mu     sync.Mutex
		merged = plan.NewCounters()
		got    int
		wg     sync.WaitGroup
	)
	for _, l := range parts {
		wg.Add(1)
		go func(l exec.Location) {
			defer wg.Done()
			c, err := d.countersOf(ctx, l, dial)
			if err != nil {
				return // skipped, not fatal — see the doc comment
			}
			mu.Lock()
			merged.Merge(c)
			got++
			mu.Unlock()
		}(l)
	}
	wg.Wait()

	if got == 0 {
		return d.base.localStats()
	}
	stats := plan.StatsOf(merged)
	d.statsMu.Lock()
	d.stats, d.statsAt = stats, time.Now()
	d.statsMu.Unlock()
	return stats, nil
}

// countersOf reads one partition's counters, locally or over the wire.
func (d *Distributed) countersOf(ctx context.Context, l exec.Location,
	dial peerDialer) (plan.Counters, error) {
	if l.Local {
		labels, etypes, outSrc, inSrc, vertices, err := d.cn.PartitionCounters(l.PID)
		if err != nil {
			return plan.Counters{}, err
		}
		return plan.Counters{
			Labels: labels, ETypes: etypes, OutSrc: outSrc, InSrc: inSrc,
			Vertices: vertices,
		}, nil
	}
	cl, err := dial.Expansion(l.Node)
	if err != nil {
		return plan.Counters{}, err
	}
	resp, err := cl.PartitionStats(ctx, &rpc.PartitionStatsRequest{Pid: l.PID})
	if err != nil {
		return plan.Counters{}, err
	}
	if e := resp.GetError(); e != "" {
		// Never mistaken for an empty partition: zero counters would tell
		// the planner it had found the cheapest thing in the cluster to
		// anchor on.
		return plan.Counters{}, fmt.Errorf("server: partition %d statistics: %s", l.PID, e)
	}
	return plan.Counters{
		Labels:   narrow(resp.GetLabelCounts()),
		ETypes:   narrow(resp.GetEtypeCounts()),
		OutSrc:   narrow(resp.GetOutSourceCounts()),
		InSrc:    narrow(resp.GetInSourceCounts()),
		Vertices: resp.GetVertices(),
	}, nil
}

// narrow converts the uint32 keys a protobuf map requires back to the label
// and edge-type ids they are. proto3 has no uint16 key type.
func narrow(m map[uint32]uint64) map[uint16]uint64 {
	out := make(map[uint16]uint64, len(m))
	for k, v := range m {
		out[uint16(k)] = v
	}
	return out
}

// Run plans a query and executes it across the cluster.
func (d *Distributed) Run(ctx context.Context, query string,
	params map[string]any) (bolt.Result, error) {
	lp, lit, err := d.base.planWith(query, d.statsProvider(ctx))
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
	// ONE read timestamp for the whole query, taken once here and used by
	// every partition it touches. That is what makes a traversal spanning
	// partitions see a single moment rather than each partition's latest,
	// which is the inconsistency M2-7 shipped with and its exit gate
	// quiesced the graph to avoid.
	//
	// Zero on an unmanaged store, where there are no timestamps to name
	// and every read is at latest -- unchanged behaviour for a cluster
	// that has not opted in.
	readTS, err := d.readTS(ctx)
	if err != nil {
		return nil, err
	}
	// Pinned for the life of the result, not of this function: the query
	// reads lazily as rows are pulled, so releasing here would let the
	// versions it is about to read be reclaimed underneath it.
	release := func() {}
	if readTS != 0 {
		release = d.safe.Register(readTS)
		d.advanceDiscard()
	}
	// Every partition this node serves is settled at readTS on its first
	// read; see settler. Remote partitions are settled by the node serving
	// them, at the readTS each request carries. After the pin: a settle can
	// wait seconds, and meanwhile readTS must stay readable.
	gate := newSettler(readTS, d.cn.Settle)
	// An external-id seek reads the base partition at compile time, below.
	if planSeeksExtID(lp) {
		if err := gate.once(ctx, d.base.pid); err != nil {
			release()
			return nil, err
		}
	}

	// Every read source below routes by dir. On a managed store each
	// partition's range at readTS must be dir's, or the answer can be short
	// (see checkDirectory). On an unmanaged one there is no snapshot: the
	// ranges are checked at latest now, and again once the rows are drained
	// (verify, below), so a split during the query is refused too.
	if err := d.checkDirectory(ctx, loc, dial, gate, readTS); err != nil {
		release()
		return nil, err
	}
	var verify func() error
	if readTS == 0 {
		verify = func() error { return d.checkDirectory(ctx, loc, dial, gate, 0) }
	}

	local := &localSources{store: d.cn.Store(), hosts: d.cn.Hosts,
		etypes: etypes, readTS: readTS, gate: gate, ctx: ctx,
		built: map[uint32]*exec.KVCursorSource{}}
	src := exec.NewRoutedCursorSource(ctx, loc, dial, local, etypes)
	src.SetReadTS(readTS)

	txn, err := d.cn.Store().NewReadTxn(readTS)
	if err != nil {
		src.Close()
		local.Close()
		release()
		return nil, err
	}
	// Names through a Reader, as in planWith: a registry that could not
	// be asked must fail the query, not compile it on "unknown".
	rd := d.base.cat.Reader()
	env := plan.Env{
		Cursors: src,
		// Properties and labels are read from the BASE partition only.
		// exec.KVPropertySource is bound to one pid, so a query that
		// projects a property of a remote vertex binds null. Remote
		// property fetch is a second RPC shape and is not part of M2-7 —
		// the exit gate projects vertex ids for exactly this reason.
		Props:  exec.NewKVPropertySource(txn, d.base.pid),
		Labels: exec.NewKVLabelSource(txn, d.base.pid),
		Txn:    txn, PID: d.base.pid, Params: merged, Cat: rd,
		// A CALL here runs across the cluster: each partition's vertex work
		// happens on the node that owns it, and this node only coordinates.
		Procedures: NewProcedureRunner(d.base, d),
		Ctx:        ctx,
	}
	scan := exec.NewRoutedScanner(ctx, loc, dial,
		clusterLabels{cn: d.cn, gate: gate, ctx: ctx, readTS: readTS})
	scan.SetReadTS(readTS)
	env.Scan = scan
	if d.opts.Batched {
		be := exec.NewRoutedBatchExpander(loc, dial, local, etypes)
		be.SetReadTS(readTS)
		env.Remote = be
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
	if keys := plan.CollectMetaKeys(lp, rd); !keys.Empty() {
		fetcher := exec.NewMetaFetcher(ctx, loc, dial,
			clusterMeta{cn: d.cn, gate: gate, ctx: ctx}, keys,
			exec.NewMetaCache(d.opts.MetaCacheSize))
		fetcher.SetReadTS(readTS)
		env.Props = exec.NewRoutedPropertySource(fetcher)
		env.Labels = exec.NewRoutedLabelSource(fetcher)
		env.Prefetch = fetcher
	}
	op, err := plan.Compile(lp, env)
	if rerr := rd.Err(); rerr != nil {
		err = rerr
	}
	if err != nil {
		txn.Discard()
		src.Close()
		local.Close()
		release()
		return nil, err
	}
	return &opResult{op: op, src: bothSources{src, local}, txn: txn, cols: cols,
		ctx: ctx, release: release, verify: verify}, nil
}

// clusterLabels reads a label's vertices from a partition this node
// serves, settled and at the query's read timestamp, as the remote ones
// are.
//
// It opens its own short read transaction per partition rather than reusing
// the query's: the query's transaction is bound to the base partition's
// snapshot and, more to the point, Badger transactions are not
// goroutine-safe — the scanner asks every partition concurrently.
type clusterLabels struct {
	cn     *cluster.Node
	gate   *settler
	ctx    context.Context
	readTS uint64
}

func (c clusterLabels) LabelVertices(pid uint32, label uint16) ([]uint64, error) {
	if err := c.gate.once(c.ctx, pid); err != nil {
		return nil, err
	}
	return c.cn.LabelVertices(c.readTS, pid, label)
}

// clusterMeta reads vertex metadata from whichever partition this node
// serves, once that partition has settled at the query's read timestamp.
// Each method opens its own short read transaction; the query's own
// transaction is bound to the base partition, and this reads several.
//
// The reads are at the timestamp the fetcher passes, the query's readTS,
// as the remote FetchVertexMeta's are.
type clusterMeta struct {
	cn   *cluster.Node
	gate *settler
	ctx  context.Context
}

var _ exec.LocalMeta = clusterMeta{}

func (c clusterMeta) VertexExists(ts uint64, pid uint32, vid uint64) (bool, error) {
	if err := c.gate.once(c.ctx, pid); err != nil {
		return false, err
	}
	return c.cn.VertexExists(ts, pid, vid)
}
func (c clusterMeta) VertexProp(ts uint64, pid uint32, vid uint64, prop uint16) ([]byte, bool, error) {
	if err := c.gate.once(c.ctx, pid); err != nil {
		return nil, false, err
	}
	return c.cn.VertexProp(ts, pid, vid, prop)
}
func (c clusterMeta) VertexHasLabel(ts uint64, pid uint32, vid uint64, label uint16) (bool, error) {
	if err := c.gate.once(c.ctx, pid); err != nil {
		return false, err
	}
	return c.cn.VertexHasLabel(ts, pid, vid, label)
}

// planSeeksExtID reports whether the plan looks a vertex up by external id,
// which Compile does in the base partition, through the query's own
// transaction, before any operator runs.
func planSeeksExtID(n plan.Node) bool {
	if n == nil {
		return false
	}
	if _, ok := n.(*plan.ExtIDSeek); ok {
		return true
	}
	for _, c := range plan.Children(n) {
		if planSeeksExtID(c) {
			return true
		}
	}
	return false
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
