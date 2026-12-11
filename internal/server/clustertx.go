package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/bolt"
	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/index"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/plan"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// ClusterTx is a Cypher write transaction across a cluster's partitions
// (spec "Transaction lifecycle"). Its writes are buffered by partition in
// a txn.DirectTxn and land through the direct two-phase commit at Commit,
// all or nothing.
//
// Every read is at StartTS, each partition settled there once (the read
// gate), with the transaction's own writes laid over what is read: a
// partition this node hosts is read from its store through the buffer as
// a kv.Overlay, and one it does not host through the ReadRows RPC, the
// buffered rows merged into the answer. So a statement sees every earlier
// statement's writes, on any partition. Nothing is locked before Commit,
// so a read never waits on this transaction's own locks.
//
// The write rules are txWrites', as LocalTx's are; ClusterTx is the
// storage under them. New vertex ids and edge sequence numbers come from
// the vertex counter of a partition this node hosts (see allocate) through
// Node.Write, outside the transaction: an id from a partition's counter
// lies in that partition's range, so it is unique across the cluster, and
// an abort leaves a gap. New vertices live in that partition.
//
// The start timestamp is pinned against the store's discard point for the
// transaction's life, as a query's read timestamp is.
//
// A ClusterTx is used by one caller at a time, like the Bolt session that
// owns it; a result must be read on the goroutine that ran it.
type ClusterTx struct {
	d        *Distributed
	dtx      *txn.DirectTxn
	startTS  uint64
	readOnly bool
	// commitTS is what Commit landed at; see CommitTS.
	commitTS uint64
	dir      *pd.Directory
	loc      *pdLocator
	dial     peerDialer
	gate     *settler
	// local reads every partition this node hosts at startTS through the
	// buffer. It is the transaction's, and outlives every result.
	local   *kv.Txn
	release func()
	// expires is when the transaction may no longer read; see maxTxAge.
	expires time.Time
	w       *txWrites

	mu sync.Mutex
	// ctx is the running statement's (or the commit's): what allocation
	// and remote reads run under.
	ctx     context.Context
	results []*opResult
	counted map[uint32]map[uint16]bool
	// matched holds the partitions whose range at startTS this
	// transaction has found to be the directory's (see matchTopology).
	matched map[uint32]bool
	// allocPID is the partition the last new id came from; 0 before one.
	allocPID uint32
	done     bool
	// finishing is set while finish drains open results, so a second
	// Commit or Rollback cannot start alongside it.
	finishing bool
	// failed is the first failure of a statement or a write: the
	// transaction may hold part of what failed in its buffer, so it can
	// only be rolled back.
	failed error
}

// maxTxAge is how long a transaction may stay open: a little under the pin
// that keeps its snapshot readable (SafePoint's TTL). Past the pin, what it
// reads here may have been reclaimed.
const maxTxAge = pinTTL - time.Minute

// beginError is a transaction that could not start: nothing has run, so
// unless the caller itself gave up, trying again is all there is to do.
func beginError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return err
	}
	return fmt.Errorf("%w: begin: %w", exec.ErrTransient, err)
}

// BeginTx starts a write transaction across the cluster.
func (d *Distributed) BeginTx(ctx context.Context) (*ClusterTx, error) { return d.beginTx(ctx, false) }

// beginTx starts a transaction; a read-only one refuses every write.
func (d *Distributed) beginTx(ctx context.Context, readOnly bool) (*ClusterTx, error) {
	if err := d.cn.WritesSupported(); err != nil {
		return nil, err
	}
	opened := time.Now()
	dtx, err := d.coord.Begin(ctx)
	if err != nil {
		return nil, beginError(ctx, err)
	}
	start := dtx.StartTS()
	// Pinned before anything reads at start, for the transaction's life;
	// released once, by whichever of Commit and Rollback ends it.
	unpin := d.safe.Register(start)
	var once sync.Once
	release := func() { once.Do(unpin) }
	d.advanceDiscard()
	fail := func(err error) (*ClusterTx, error) {
		_ = dtx.Rollback(ctx)
		release()
		return nil, beginError(ctx, err)
	}
	dir, err := d.pc.Directory(ctx)
	if err != nil {
		return fail(err)
	}
	local, err := d.cn.Store().NewReadTxn(start)
	if err != nil {
		return fail(err)
	}
	local.SetOverlay(dtx.Overlay())
	t := &ClusterTx{
		d: d, dtx: dtx, startTS: start, readOnly: readOnly, dir: dir,
		loc:   &pdLocator{dir: dir, self: d.cn.ID()},
		dial:  peerDialer{reg: d.cn.Peers()},
		gate:  newSettler(start, d.cn.Settle),
		local: local, release: release, ctx: ctx,
		expires: opened.Add(maxTxAge),
		counted: map[uint32]map[uint16]bool{},
		matched: map[uint32]bool{},
	}
	t.w = &txWrites{s: t, cat: d.base.cat, live: t.live}
	// Each written partition's commit lands the names of the labels, edge
	// types and properties its rows use, so a reader of the partition's
	// own catalog (the delta stream, features, a split) can name every id
	// they hold. Only those: what this node has learned besides can be
	// more than one commit may carry.
	dtx.SetCarried(t.namesUsed)
	return t, nil
}

// namesUsed is the catalog rows naming every id this transaction's writes
// to pid hold: labels (label-index and ext-id rows), edge types (adjacency
// rows) and property keys (vertex properties, and those in an edge's
// property map). Idempotent rows of names the registry already holds.
func (t *ClusterTx) namesUsed(pid uint32) []kv.Op {
	seen := map[[2]uint16]bool{}
	var entries []catalog.Entry
	cat := t.d.base.cat
	use := func(ns uint8, id uint16) {
		key := [2]uint16{uint16(ns), id}
		if id == 0 || seen[key] {
			return
		}
		seen[key] = true
		var (
			name string
			err  error
		)
		switch ns {
		case catalog.NSLabel:
			name, err = cat.LabelNameErr(id)
		case catalog.NSEdgeType:
			name, err = cat.EdgeTypeNameErr(id)
		default:
			name, err = cat.PropNameErr(id)
		}
		if err == nil && name != "" {
			entries = append(entries, catalog.Entry{NS: ns, ID: id, Name: name})
		}
	}
	for _, op := range t.dtx.Buffered(pid, kv.PartitionPrefix(pid)) {
		k := op.Key
		if op.Delete || len(k) <= kv.HdrLen {
			continue // a removed row names nothing that stays
		}
		switch kv.Tag(k[kv.PIDLen]) {
		case kv.TagLabelIndex, kv.TagExtID:
			if len(k) >= kv.HdrLen+2 {
				use(catalog.NSLabel, binary.BigEndian.Uint16(k[kv.HdrLen:]))
			}
		case kv.TagVertexProp:
			if len(k) == kv.PropKeyLen {
				use(catalog.NSProp, binary.BigEndian.Uint16(k[kv.HdrLen+8:]))
			}
		case kv.TagAdjOut, kv.TagAdjIn:
			if len(k) == kv.AdjKeyLen {
				use(catalog.NSEdgeType, binary.BigEndian.Uint16(k[kv.HdrLen+8:]))
			}
			if kv.Tag(k[kv.PIDLen]) == kv.TagAdjOut {
				if props, err := exec.DecodePropMap(op.Val); err == nil {
					for p := range props {
						use(catalog.NSProp, p)
					}
				}
			}
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].NS != entries[j].NS {
			return entries[i].NS < entries[j].NS
		}
		return entries[i].ID < entries[j].ID
	})
	return catalog.EntryOps(pid, entries)
}

// StartTS is the snapshot every read of the transaction is made at.
func (t *ClusterTx) StartTS() uint64 { return t.startTS }

// Run executes one statement inside the transaction.
func (t *ClusterTx) Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error) {
	if err := t.live(); err != nil {
		return nil, err
	}
	if err := finishWrites(t.open()); err != nil {
		return nil, t.fail(err)
	}
	t.setCtx(ctx)
	d := t.d
	lp, lit, err := d.base.planWith(query, d.statsProvider(ctx))
	if err != nil {
		return nil, t.fail(err)
	}
	merged := make(map[string]any, len(lit)+len(params))
	for k, v := range lit {
		merged[k] = v
	}
	for k, v := range params {
		merged[k] = v
	}
	view := clusterView{t}
	rd := d.base.cat.Reader()
	env := plan.Env{
		Cursors:  view,
		Props:    view,
		Labels:   view,
		Vertices: view,
		Edges:    view,
		PID:      d.base.pid, Params: merged, Cat: rd,
		Procedures: NewProcedureRunner(d.base, d),
		Ctx:        ctx,
	}
	if !t.readOnly {
		// Without them a write clause fails to compile (exec.ErrReadOnly),
		// before it registers a name.
		env.Writer, env.Ensure = t, d.base.cat
	}
	op, err := plan.Compile(lp, env)
	if rerr := rd.Err(); rerr != nil {
		err = rerr
	}
	if err != nil {
		return nil, t.fail(err)
	}
	// No txn and no pin of its own: both are the transaction's, and
	// outlive every result it runs.
	res := &opResult{op: op, src: noClose{}, cols: plan.Columns(lp), ctx: ctx, rel: relationshipOf(view, rd),
		live: t.unexpired, writes: plan.Writes(lp)}
	t.mu.Lock()
	t.results = append(t.results, res)
	t.mu.Unlock()
	return res, nil
}

// open is the statements run so far.
func (t *ClusterTx) open() []*opResult {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.results)
}

type noClose struct{}

func (noClose) Close() {}

func (t *ClusterTx) setCtx(ctx context.Context) {
	t.mu.Lock()
	t.ctx = ctx
	t.mu.Unlock()
}

func (t *ClusterTx) context() context.Context {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ctx
}

// finish ends the transaction: results still open are drained first when
// drain is set (a commit includes every write its statements would make),
// then closed, and the read snapshot released. The start timestamp stays
// pinned until the caller releases it.
func (t *ClusterTx) finish(drain bool) error {
	t.mu.Lock()
	if t.done || t.finishing {
		t.mu.Unlock()
		return errTxFinished
	}
	t.finishing = true
	results := t.results
	t.results = nil
	t.mu.Unlock()
	// Drain BEFORE the transaction is marked done: a statement nobody
	// pulled writes as it is drained, through the TxWriter methods, which
	// refuse a finished transaction.
	for _, r := range results {
		if drain && !r.done {
			for r.Next() {
			}
		}
	}
	t.mu.Lock()
	t.done = true
	first := t.failed
	t.mu.Unlock()
	for _, r := range results {
		if err := r.Err(); err != nil && first == nil {
			first = err
		}
		r.Close()
	}
	t.local.Discard()
	return first
}

// Commit lands the transaction across every partition it wrote, all or
// nothing. A conflict -- another transaction wrote or holds a key this one
// wrote or depends on -- returns an error matching exec.ErrConflict, and
// nothing was written; so does a commit a resolver rolled back after its
// locks' TTL. A commit cut off while deciding returns exec.ErrCommitUnknown:
// it may have committed.
func (t *ClusterTx) Commit(ctx context.Context) error {
	t.setCtx(ctx)
	defer t.release()
	expired := t.unexpired()
	err := t.finish(expired == nil)
	if err == nil {
		err = expired
	}
	if err != nil {
		if errors.Is(err, errTxFinished) {
			return err
		}
		_ = t.dtx.Rollback(ctx)
		return fmt.Errorf("server: transaction failed and was rolled back: %w", err)
	}
	ts, err := t.dtx.Commit(ctx)
	if err != nil {
		return commitError(err)
	}
	t.commitTS = ts
	return nil
}

// CommitTS is the timestamp a committed transaction landed at: its start,
// if it wrote nothing.
func (t *ClusterTx) CommitTS() uint64 { return t.commitTS }

// commitError maps the coordinator's outcome to what a client acts on.
func commitError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, txn.ErrCommitInDoubt):
		return fmt.Errorf("%w: %w", exec.ErrCommitUnknown, err)
	case errors.Is(err, txn.ErrConflict), errors.Is(err, txn.ErrNoLock), errors.Is(err, txn.ErrAlreadyRolledBack),
		errors.Is(err, txn.ErrMoved):
		// Each is retryable from a new start: a conflict; a resolver that
		// rolled the transaction back past its TTL (met by its commit, or
		// by a prewrite still to come); a partition that
		// moved under a stale route, which a new start routes afresh.
		return fmt.Errorf("%w: %w", exec.ErrConflict, err)
	case errors.Is(err, txn.ErrTxnTooLarge):
		return fmt.Errorf("%w: %w", exec.ErrTxnTooLarge, err)
	case errors.Is(err, txn.ErrAborted):
		return fmt.Errorf("%w: %w", exec.ErrTransient, err)
	}
	return err
}

// remoteReadError reports a failed remote read. A read the serving node
// refused as below its discard point -- this transaction's start is pinned
// only on its own node -- is transient: retried from a new start it reads
// a version that is still there. So is a node that could not be reached:
// the retry routes afresh.
func remoteReadError(pid uint32, node uint64, err error) error {
	if c := status.Code(err); c == codes.Aborted || c == codes.Unavailable {
		return fmt.Errorf("%w: read partition %d on node %d: %w", exec.ErrTransient, pid, node, err)
	}
	return fmt.Errorf("server: read partition %d on node %d: %w", pid, node, err)
}

// Rollback abandons the transaction. Nothing was staged on any partition,
// so there is nothing to undo. Rolling back a finished transaction is a
// no-op.
func (t *ClusterTx) Rollback(ctx context.Context) error {
	if err := t.finish(false); errors.Is(err, errTxFinished) {
		return nil
	}
	_ = t.dtx.Rollback(ctx)
	t.release()
	return nil
}

var _ exec.TxWriter = (*ClusterTx)(nil)

// unexpired refuses a transaction open too long to still read its snapshot.
func (t *ClusterTx) unexpired() error {
	if time.Now().Before(t.expires) {
		return nil
	}
	return fmt.Errorf("%w: the transaction has been open longer than %v", exec.ErrTransient, maxTxAge)
}

// live refuses work on a finished, failed or expired transaction.
func (t *ClusterTx) live() error {
	if err := t.unexpired(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errTxFinished
	}
	if t.failed != nil {
		return fmt.Errorf("server: transaction failed; only a rollback is possible: %w", t.failed)
	}
	return nil
}

// fail records err as the transaction's failure, if it is the first.
func (t *ClusterTx) fail(err error) error {
	if err == nil {
		return nil
	}
	t.mu.Lock()
	if t.failed == nil {
		t.failed = err
	}
	t.mu.Unlock()
	return err
}

// The TxWriter methods: txWrites' rules over this transaction. Each
// reports its failure through fail.

func (t *ClusterTx) CreateVertex(labels []uint16, props map[uint16]exec.Value) (uint64, error) {
	vid, err := t.w.createVertex(labels, props)
	return vid, t.fail(err)
}

func (t *ClusterTx) SetProp(vid uint64, prop uint16, v exec.Value) error {
	return t.fail(t.w.setProp(vid, prop, v))
}

func (t *ClusterTx) RemoveProp(vid uint64, prop uint16) error {
	return t.fail(t.w.removeProp(vid, prop))
}

func (t *ClusterTx) AddLabels(vid uint64, labels []uint16) error {
	return t.fail(t.w.addLabels(vid, labels))
}

func (t *ClusterTx) RemoveLabels(vid uint64, labels []uint16) error {
	return t.fail(t.w.removeLabels(vid, labels))
}

func (t *ClusterTx) CreateEdge(src, dst uint64, etype uint16, props map[uint16]exec.Value) (exec.EdgeRef, error) {
	e, err := t.w.createEdge(src, dst, etype, props)
	return e, t.fail(err)
}

func (t *ClusterTx) DeleteEdge(e exec.EdgeRef) error { return t.fail(t.w.deleteEdge(e)) }

func (t *ClusterTx) SetEdgeProp(e exec.EdgeRef, prop uint16, v exec.Value) error {
	return t.fail(t.w.setEdgeProp(e, prop, v))
}

func (t *ClusterTx) RemoveEdgeProp(e exec.EdgeRef, prop uint16) error {
	return t.fail(t.w.setEdgeProp(e, prop, exec.Null()))
}

func (t *ClusterTx) DeleteVertex(vid uint64, detach bool) error {
	return t.fail(t.w.deleteVertex(vid, detach))
}

// ClusterTx is the txStore under its write rules: every partition, each
// read at startTS through the buffer, each write buffered under the
// partition its key names.
var _ txStore = (*ClusterTx)(nil)

func pidOf(key []byte) uint32 { return binary.BigEndian.Uint32(key) }

// hosted settles pid at startTS once and reports whether this node reads
// it locally: whether the directory read at Begin, which routes every
// remote read too, names this node a voter of it.
func (t *ClusterTx) hosted(pid uint32) (bool, error) {
	l, err := t.loc.locatePartition(pid)
	if err != nil {
		return false, err
	}
	if !l.Local {
		return false, nil
	}
	if !t.d.cn.Hosts(pid) {
		// The partition left this node after the transaction began; its
		// snapshot here is gone, and a new start routes afresh.
		return false, fmt.Errorf("%w: partition %d left this node during the transaction", exec.ErrTransient, pid)
	}
	if err := t.gate.once(t.context(), pid); err != nil {
		return false, err
	}
	return true, nil
}

// matchTopology refuses to read pid by a directory that disagrees with
// the range pid held at startTS.
//
// The directory is PD's and lags the stores: a split or merge applies on
// the replicas first, PD hears of it from the partition leader's next
// heartbeat, and every node serves its cached copy (DirectoryTTL, and up
// to MaxDirectoryAge while a refresh runs in the background) meanwhile. A
// transaction that starts after a split but routes by a directory from
// before it reads the parent at startTS, finds the moved vertices
// tombstoned there by the split, and never asks the child, which is not
// in its directory. Nothing fails; the vertices are simply not there. A
// label scan came back short by a whole partition's accounts that way, and
// a seek by id matched nothing.
//
// So the first read of each partition compares the partition's own range
// record at startTS -- versioned, and on a replica settled at startTS --
// with the directory's range for it. Equal: the directory routes this
// snapshot exactly for that partition, and a scan over every partition the
// directory lists, each matching, covers the keyspace once. Different: the
// directory is from another topology than the snapshot's, so the read is
// refused as transient and the cached directory invalidated; the client's
// retry starts afresh with a directory fetched from PD. That includes the
// rare directory NEWER than the snapshot (a split between the two),
// where reading by it would be right for some rows and not others; its
// retry simply starts after the split. A partition with no record at
// startTS -- merged away, born after it, or not yet given one -- is a
// mismatch too in a directory of more than one partition; see matchRange.
func (t *ClusterTx) matchTopology(pid uint32, local bool) error {
	t.mu.Lock()
	done := t.matched[pid]
	t.mu.Unlock()
	if done {
		return nil
	}
	want, ok := t.dir.Partitions[pid]
	if !ok {
		return fmt.Errorf("server: partition %d is not in the directory", pid)
	}
	key := kv.PartitionRangeKey(pid)
	var (
		v     []byte
		found bool
	)
	if local {
		b, err := t.local.Get(key)
		switch {
		case errors.Is(err, kv.ErrNotFound):
		case err != nil:
			return err
		default:
			v, found = b, true
		}
	} else {
		resp, err := t.readRows(pid, &rpc.ReadRowsRequest{Pid: pid, ReadTs: t.startTS, Keys: [][]byte{key}})
		if err != nil {
			return err
		}
		for _, r := range resp.GetRows() {
			if bytes.Equal(r.GetKey(), key) {
				v, found = r.GetValue(), true
			}
		}
	}
	if err := matchRange(pid, v, found, want.Range, len(t.dir.Partitions)); err != nil {
		if errors.Is(err, exec.ErrTransient) {
			t.d.pc.InvalidateDirectory()
		}
		return err
	}
	t.mu.Lock()
	t.matched[pid] = true
	t.mu.Unlock()
	return nil
}

func (t *ClusterTx) get(key []byte) ([]byte, error) {
	if len(key) < kv.PIDLen {
		return nil, fmt.Errorf("server: key %x names no partition", key)
	}
	pid := pidOf(key)
	local, err := t.hosted(pid)
	if err != nil {
		return nil, err
	}
	if err := t.matchTopology(pid, local); err != nil {
		return nil, err
	}
	if local {
		return t.local.Get(key)
	}
	if v, deleted, ok := t.dtx.Get(pid, key); ok {
		if deleted {
			return nil, kv.ErrNotFound
		}
		return v, nil
	}
	resp, err := t.readRows(pid, &rpc.ReadRowsRequest{Pid: pid, ReadTs: t.startTS, Keys: [][]byte{key}})
	if err != nil {
		return nil, err
	}
	for _, r := range resp.GetRows() {
		if bytes.Equal(r.GetKey(), key) {
			return r.GetValue(), nil
		}
	}
	return nil, kv.ErrNotFound
}

func (t *ClusterTx) scan(prefix []byte, fn func(k, v []byte) error) error {
	if len(prefix) < kv.PIDLen {
		return fmt.Errorf("server: prefix %x names no partition", prefix)
	}
	pid := pidOf(prefix)
	local, err := t.hosted(pid)
	if err != nil {
		return err
	}
	if err := t.matchTopology(pid, local); err != nil {
		return err
	}
	if local {
		return t.local.ScanPrefix(prefix, fn)
	}
	// The partition's rows, in key order, with the buffer's laid over
	// them: a buffered put replaces or adds a row, a buffered delete
	// hides one.
	ov := t.dtx.Buffered(pid, prefix)
	oi := 0
	emitOverlay := func(upTo []byte) error {
		for ; oi < len(ov) && (upTo == nil || bytes.Compare(ov[oi].Key, upTo) < 0); oi++ {
			if !ov[oi].Delete {
				if err := fn(ov[oi].Key, ov[oi].Val); err != nil {
					return err
				}
			}
		}
		return nil
	}
	var after []byte
	for {
		resp, err := t.readRows(pid, &rpc.ReadRowsRequest{Pid: pid, ReadTs: t.startTS,
			Prefix: prefix, StartAfter: after})
		if err != nil {
			return err
		}
		for _, r := range resp.GetRows() {
			k := r.GetKey()
			if err := emitOverlay(k); err != nil {
				return err
			}
			if oi < len(ov) && bytes.Equal(ov[oi].Key, k) {
				continue // the buffer's version, emitted (or hidden) next
			}
			if err := fn(k, r.GetValue()); err != nil {
				return err
			}
		}
		rows := resp.GetRows()
		if !resp.GetMore() || len(rows) == 0 {
			break
		}
		after = rows[len(rows)-1].GetKey()
	}
	return emitOverlay(nil)
}

// readRows asks the node serving pid for raw rows at startTS; that node
// settles pid there first.
func (t *ClusterTx) readRows(pid uint32, req *rpc.ReadRowsRequest) (*rpc.ReadRowsResponse, error) {
	l, err := t.loc.locatePartition(pid)
	if err != nil {
		return nil, err
	}
	cl, err := t.dial.Expansion(l.Node)
	if err != nil {
		return nil, err
	}
	ctx := t.context()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, rpc.MaxDeadline)
		defer cancel()
	}
	resp, err := cl.ReadRows(ctx, req)
	if err != nil {
		return nil, remoteReadError(pid, l.Node, err)
	}
	return resp, nil
}

func (t *ClusterTx) put(key, val []byte) { t.dtx.Put(pidOf(key), key, val) }
func (t *ClusterTx) del(key []byte)      { t.dtx.Delete(pidOf(key), key) }

func (t *ClusterTx) addCounter(key []byte, delta int64) {
	pid := pidOf(key)
	// A label's cardinality counter: remember the label, which a vertex
	// delete must check even before its counter lands.
	if len(key) == kv.HdrLen+4 && kv.Tag(key[kv.PIDLen]) == kv.TagStats &&
		binary.BigEndian.Uint16(key[kv.HdrLen:]) == 2 {
		t.mu.Lock()
		if t.counted[pid] == nil {
			t.counted[pid] = map[uint16]bool{}
		}
		t.counted[pid][binary.BigEndian.Uint16(key[kv.HdrLen+2:])] = true
		t.mu.Unlock()
	}
	t.dtx.AddCounter(pid, key, delta)
}

func (t *ClusterTx) recordRead(key []byte) {
	pid := pidOf(key)
	t.dtx.RecordRead(pid, key)
	if kv.Tag(key[kv.PIDLen]) == kv.TagExtID {
		// Which partitions' dictionaries it asked is part of the answer. A
		// split since the start makes a partition nobody asked, and a merge
		// retires one; each rewrites the range of one that was.
		t.dtx.RecordRead(pid, kv.PartitionRangeKey(pid))
	}
}

func (t *ClusterTx) readVertex(pid uint32, vid uint64, labelsOnly bool) {
	t.dtx.RecordVertex(pid, vid, labelsOnly)
}

func (t *ClusterTx) countedLabels(pid uint32) []uint16 {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]uint16, 0, len(t.counted[pid]))
	for l := range t.counted[pid] {
		out = append(out, l)
	}
	return out
}

func (t *ClusterTx) route(vid uint64) (uint32, error) {
	p, err := t.dir.Route(vid)
	if err != nil {
		return 0, err
	}
	return p.ID, nil
}

// allocate takes a fresh id from the vertex counter of a partition this
// node hosts now, in its recorded range: its own committed write, outside
// the transaction.
//
// The engine's base partition first, then the others in order, and each
// later id from the one that worked last. The base is only where the
// engine started: it can be merged away or moved off this node, and its
// range can fill up, and none of those is a reason for CREATE to stop
// here while another partition has room.
//
// Bounded by allocTimeout: a session's context has no deadline, and a
// partition that has lost its quorum answers nobody.
func (t *ClusterTx) allocate() (uint64, error) {
	ctx, cancel := context.WithTimeout(t.context(), allocTimeout)
	defer cancel()
	var first error
	for _, pid := range t.allocators() {
		id, err := t.d.cn.NextVertexID(ctx, pid)
		if err == nil {
			t.allocPID = pid
			return id, nil
		}
		if first == nil || errors.Is(first, kv.ErrRangeExhausted) {
			first = err // a full range is the least of what went wrong
		}
		if !errors.Is(err, kv.ErrRangeExhausted) && !errors.Is(err, cluster.ErrSealed) &&
			!errors.Is(err, cluster.ErrNotHosted) && !errors.Is(err, cluster.ErrNoRange) &&
			!errors.Is(err, raft.ErrProposalDropped) {
			break
		}
	}
	if first == nil {
		return 0, fmt.Errorf("%w: allocate a vertex id: this node hosts no partition", exec.ErrTransient)
	}
	if t.context().Err() == nil && errors.Is(first, context.DeadlineExceeded) {
		return 0, fmt.Errorf("%w: allocate a vertex id: %w", exec.ErrTransient, first)
	}
	return 0, allocError(first, t.d.cn.PDLinked())
}

// allocators is the partitions to ask for an id, in order: those this node
// is a member of that the transaction's directory routes to. A partition
// younger than the directory issues ids the transaction would route to its
// parent, and fail to commit.
func (t *ClusterTx) allocators() []uint32 {
	var pids []uint32
	for _, pid := range t.d.cn.Partitions() {
		if _, ok := t.dir.Partitions[pid]; ok && !t.d.cn.RemovedFrom(pid) {
			pids = append(pids, pid)
		}
	}
	prefer := t.allocPID
	if prefer == 0 {
		prefer = t.d.base.pid
	}
	if i := slices.Index(pids, prefer); i > 0 {
		pids = slices.Insert(slices.Delete(pids, i, i+1), 0, prefer)
	}
	return pids
}

// allocTimeout is how long one id allocation may take: long past any
// failover.
const allocTimeout = 30 * time.Second

// allocError classifies a failed id allocation. Two failures are passing
// states of the cluster, not of the statement, and the client is told it
// may retry rather than handed a database error no driver retries: a
// proposal dropped for want of a leader (an election under way) appended
// nothing, and a partition that has not adopted its range from PD yet
// does so on its next heartbeat. An id is outside the transaction anyway.
//
// The second only while the node is linked to PD (pdLinked): its heartbeat
// loop is what adopts a range. Without it nothing ever will, and retrying
// would only run the driver out of time; the ranges must be set (SetRange).
func allocError(err error, pdLinked bool) error {
	switch {
	case errors.Is(err, raft.ErrProposalDropped), errors.Is(err, cluster.ErrWriteConflict),
		errors.Is(err, cluster.ErrSealed), errors.Is(err, cluster.ErrNotHosted):
		// A conflict only when the barrier between two attempts failed; a
		// seal while the partition is merged into another.
		return fmt.Errorf("%w: allocate a vertex id: %w", exec.ErrTransient, err)
	case errors.Is(err, cluster.ErrNoRange) && pdLinked:
		return fmt.Errorf("%w: allocate a vertex id: %w", exec.ErrTransient, err)
	case errors.Is(err, cluster.ErrNoRange):
		return fmt.Errorf("server: allocate a vertex id: %w (a cluster of several partitions "+
			"without PD needs every partition's range set with SetRange)", err)
	}
	return err
}

func (t *ClusterTx) newVertex() (uint32, uint64, error) {
	vid, err := t.allocate()
	if err != nil {
		return 0, 0, err
	}
	pid, err := t.route(vid)
	return pid, vid, err
}

func (t *ClusterTx) newSeq() (uint64, error) { return t.allocate() }

func (t *ClusterTx) partitions() ([]uint32, error) {
	out := make([]uint32, 0, len(t.dir.Partitions))
	for _, l := range t.loc.Partitions() {
		out = append(out, l.PID)
	}
	return out, nil
}

func (t *ClusterTx) touch(...uint64) {}

// clusterView is a ClusterTx's reads, as the exec sources a statement
// compiles against: adjacency, properties, labels, edges and vertex
// lookups, each routed to the partition that owns the vertex and read
// through the transaction's view (get and scan).
//
// Each answer is materialised when it is asked for, so what a statement
// reads is the buffer as it stood then; an Eager between a write and a
// later read keeps a statement from reading its own writes mid-scan.
type clusterView struct{ t *ClusterTx }

var (
	_ exec.TypedCursorSource  = clusterView{}
	_ exec.PropertySource     = clusterView{}
	_ exec.EdgePropertySource = clusterView{}
	_ exec.PropertyLister     = clusterView{}
	_ exec.LabelSource        = clusterView{}
	_ exec.EdgeSource         = clusterView{}
	_ exec.VertexFinder       = clusterView{}
)

func (v clusterView) Out(vid uint64) index.Cursor { return v.neighbours(vid, true, nil) }
func (v clusterView) In(vid uint64) index.Cursor  { return v.neighbours(vid, false, nil) }
func (v clusterView) OutTyped(vid uint64, types []uint16) index.Cursor {
	return v.neighbours(vid, true, types)
}
func (v clusterView) InTyped(vid uint64, types []uint16) index.Cursor {
	return v.neighbours(vid, false, types)
}

// neighbours is vid's out- or in-neighbours over types (empty: every
// type), sorted and each once, as a cursor.
func (v clusterView) neighbours(vid uint64, out bool, types []uint16) index.Cursor {
	edges, err := v.Edges(vid, out, types)
	if err != nil {
		return index.NewErrCursor(err)
	}
	keys := make([]uint64, 0, len(edges))
	for _, e := range edges {
		if out {
			keys = append(keys, e.Dst)
		} else {
			keys = append(keys, e.Src)
		}
	}
	slices.Sort(keys)
	return index.NewSliceCursor(slices.Compact(keys))
}

func (v clusterView) Edges(vid uint64, out bool, types []uint16) ([]exec.EdgeRef, error) {
	pid, err := v.t.route(vid)
	if err != nil {
		return nil, err
	}
	tag := kv.TagAdjIn
	if out {
		tag = kv.TagAdjOut
	}
	var prefixes [][]byte
	if len(types) == 0 {
		prefixes = [][]byte{binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(pid, tag), vid)}
	}
	for _, et := range types {
		if out {
			prefixes = append(prefixes, kv.AdjOutPrefix(pid, vid, et))
		} else {
			prefixes = append(prefixes, kv.AdjInPrefix(pid, vid, et))
		}
	}
	var refs []exec.EdgeRef
	for _, prefix := range prefixes {
		if err := v.t.scan(prefix, func(k, _ []byte) error {
			if len(k) != kv.AdjKeyLen {
				return fmt.Errorf("server: adjacency key is %d bytes, want %d", len(k), kv.AdjKeyLen)
			}
			_, _, src, et, dst, seq := kv.ParseAdjKey(k)
			refs = append(refs, exec.EdgeRef{Src: src, Dst: dst, EType: et, Seq: seq})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return refs, nil
}

func (v clusterView) Prop(vid uint64, prop uint16) (exec.Value, error) {
	pid, err := v.t.route(vid)
	if err != nil {
		return exec.Null(), err
	}
	b, err := v.t.get(kv.VertexPropKey(pid, vid, prop))
	if errors.Is(err, kv.ErrNotFound) {
		return exec.Null(), nil
	}
	if err != nil {
		return exec.Null(), err
	}
	return exec.DecodeValue(b)
}

func (v clusterView) VertexProps(vid uint64) (map[uint16]exec.Value, error) {
	pid, err := v.t.route(vid)
	if err != nil {
		return nil, err
	}
	out := map[uint16]exec.Value{}
	prefix := binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(pid, kv.TagVertexProp), vid)
	err = v.t.scan(prefix, func(k, b []byte) error {
		if len(k) != len(prefix)+2 {
			return fmt.Errorf("server: property key is %d bytes, want %d", len(k), len(prefix)+2)
		}
		val, err := exec.DecodeValue(b)
		if err != nil {
			return err
		}
		if !val.IsNull() {
			out[binary.BigEndian.Uint16(k[len(prefix):])] = val
		}
		return nil
	})
	return out, err
}

// edgeRow reads an edge's adjacency-out row, where its properties live.
func (v clusterView) edgeRow(e exec.EdgeRef) ([]byte, bool, error) {
	pid, err := v.t.route(e.Src)
	if err != nil {
		return nil, false, err
	}
	b, err := v.t.get(kv.AdjOutKey(pid, e.Src, e.EType, e.Dst, e.Seq))
	if errors.Is(err, kv.ErrNotFound) {
		return nil, false, nil
	}
	return b, err == nil, err
}

func (v clusterView) EdgeProps(e exec.EdgeRef) (map[uint16]exec.Value, error) {
	b, ok, err := v.edgeRow(e)
	if err != nil || !ok {
		return map[uint16]exec.Value{}, err
	}
	return exec.DecodePropMap(b)
}

func (v clusterView) EdgeProp(e exec.EdgeRef, prop uint16) (exec.Value, error) {
	props, err := v.EdgeProps(e)
	if err != nil {
		return exec.Null(), err
	}
	if val, ok := props[prop]; ok {
		return val, nil
	}
	return exec.Null(), nil
}

func (v clusterView) HasLabel(vid uint64, label uint16) (bool, error) {
	pid, err := v.t.route(vid)
	if err != nil {
		return false, err
	}
	_, err = v.t.get(kv.LabelIndexKey(pid, label, vid))
	if errors.Is(err, kv.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// LabelVertices lists label's vertices (0: every vertex) in every
// partition, in partition order. Each partition's list is read whole
// before fn sees any of it, so fn may write.
func (v clusterView) LabelVertices(label uint16, fn func(vid uint64) error) error {
	pids, err := v.t.partitions()
	if err != nil {
		return err
	}
	for _, pid := range pids {
		prefix := kv.LabelIndexPrefix(pid, label)
		if label == 0 {
			prefix = kv.PartitionTagPrefix(pid, kv.TagVertexStub)
		}
		var vids []uint64
		if err := v.t.scan(prefix, func(k, _ []byte) error {
			if len(k) < 8 {
				return fmt.Errorf("server: index key is %d bytes", len(k))
			}
			vids = append(vids, binary.BigEndian.Uint64(k[len(k)-8:]))
			return nil
		}); err != nil {
			return err
		}
		sort.Slice(vids, func(i, j int) bool { return vids[i] < vids[j] })
		for _, vid := range vids {
			if err := fn(vid); err != nil {
				return err
			}
		}
	}
	return nil
}

// ExtIDVertex looks ext up in every partition's dictionary (each entry
// lives with its vertex) and returns the first holder.
func (v clusterView) ExtIDVertex(label uint16, ext uint64) (uint64, bool, error) {
	pids, err := v.t.partitions()
	if err != nil {
		return 0, false, err
	}
	for _, pid := range pids {
		vid, ok, err := v.t.w.lookupExtID(pid, label, ext)
		if err != nil || ok {
			return vid, ok, err
		}
	}
	return 0, false, nil
}
