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

	"triegraph/internal/bolt"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/plan"
)

// LocalTx is a single-node write transaction (spec "Single-node mode").
//
// It reads one snapshot of the store, taken at Begin, with its own
// buffered writes laid over it (kv.SetOverlay), so each statement sees the
// transaction's earlier writes and nobody else's later ones. Nothing
// reaches the store before Commit, which lands the whole buffer in one
// step or not at all: first committer wins on every key the transaction
// wrote or depends on, and counters are applied as deltas, unchecked.
//
// Vertex ids and edge sequence numbers are allocated outside the
// transaction, through Node.Write, so an aborted transaction leaves gaps
// and never reuses an id.
//
// A LocalTx is used by one caller at a time, like the Bolt session that
// owns it; a result must be read on the goroutine that ran it.
type LocalTx struct {
	n        *Node
	startTS  uint64
	readOnly bool
	// commitTS is what Commit landed at; see CommitTS.
	commitTS uint64
	read     *kv.Txn
	buf      *localBuffer
	w        *txWrites
	// unpin lets the discard point past startTS.
	unpin func()

	mu      sync.Mutex
	results []*opResult
	touched []uint64
	done    bool
	// finishing is set while finish drains open results, so a second
	// Commit or Rollback cannot start alongside it.
	finishing bool
	// failed is the first failure of a statement or a write: the
	// transaction may hold part of what failed in its buffer, so it can
	// only be rolled back (Neo4j's failed transaction).
	failed error
}

// BeginTx starts a write transaction.
//
// Its snapshot is pinned against the discard point until it ends; see
// Node.pin.
func (n *Node) BeginTx(ctx context.Context) (*LocalTx, error) { return n.beginTx(ctx, false) }

// beginTx starts a transaction; a read-only one refuses every write.
func (n *Node) beginTx(ctx context.Context, readOnly bool) (*LocalTx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Pinned first, so the snapshot is at or above the pin.
	_, unpin := n.pin()
	x, ts, err := n.store.BeginTxn()
	if err != nil {
		unpin()
		return nil, err
	}
	buf := newLocalBuffer()
	x.SetOverlay(buf)
	t := &LocalTx{n: n, startTS: ts, readOnly: readOnly, read: x, buf: buf, unpin: unpin}
	t.w = &txWrites{s: t, cat: n.cat, live: t.live}
	return t, nil
}

// WritesSupported reports whether this node's store takes Cypher write
// transactions: nil, or an error matching exec.ErrWritesUnsupported that
// names the managed_store setting.
func (n *Node) WritesSupported() error {
	if n.store.Managed() {
		return nil
	}
	return fmt.Errorf("%w: this node's store is unmanaged", exec.ErrWritesUnsupported)
}

// StartTS is the snapshot every read of the transaction is made at.
func (t *LocalTx) StartTS() uint64 { return t.startTS }

var errTxFinished = errors.New("server: transaction already finished")

// Run executes one statement inside the transaction.
func (t *LocalTx) Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error) {
	if err := t.live(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	open := slices.Clone(t.results)
	t.mu.Unlock()
	if err := finishWrites(open); err != nil {
		return nil, t.fail(err)
	}
	n := t.n
	lp, lit, err := n.plan(query)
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
	src := exec.NewKVTxnCursorSource(t.read, n.pid, planEdgeTypes(lp))
	props := exec.NewKVPropertySource(t.read, n.pid)
	rd := n.cat.Reader()
	env := plan.Env{
		Cursors: src,
		Props:   props,
		Labels:  exec.NewKVLabelSource(t.read, n.pid),
		Txn:     t.read, PID: n.pid, Params: merged, Cat: rd,
		Procedures: NewProcedureRunner(n, nil),
		Ctx:        ctx,
	}
	// An unmanaged store takes no Cypher writes: its statements compile
	// read-only, so a write clause is refused at its first write, before
	// it registers a name, and reported as the store's limit rather than
	// the client's access mode.
	unsupported := n.WritesSupported()
	if !t.readOnly && unsupported == nil {
		// Without them a write clause fails to compile (exec.ErrReadOnly),
		// before it registers a name.
		env.Writer, env.Ensure = t, n.cat
	}
	op, err := plan.Compile(lp, env)
	if rerr := rd.Err(); rerr != nil {
		err = rerr
	}
	if !t.readOnly && unsupported != nil && errors.Is(err, exec.ErrReadOnly) {
		err = fmt.Errorf("%w (%w)", unsupported, err)
	}
	if err != nil {
		src.Close()
		return nil, t.fail(err)
	}
	// txn is nil: the read transaction is the LocalTx's, and outlives
	// every result it runs.
	res := &opResult{op: op, src: src, cols: plan.Columns(lp), ctx: ctx, rel: relationshipOf(props, rd),
		writes: plan.Writes(lp)}
	t.mu.Lock()
	t.results = append(t.results, res)
	t.mu.Unlock()
	return res, nil
}

// finish ends the transaction: results still open are drained first when
// drain is set (a commit includes every write its statements would make),
// then closed, and the read snapshot released.
func (t *LocalTx) finish(drain bool) error {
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
		// A result the caller already closed still remembers its failure,
		// and a failed statement may have buffered part of its writes.
		if err := r.Err(); err != nil && first == nil {
			first = err
		}
		r.Close()
	}
	t.read.Discard()
	return first
}

// Commit lands the transaction. A conflict returns an error matching
// exec.ErrConflict, and nothing was written.
func (t *LocalTx) Commit(ctx context.Context) error {
	err := t.finish(true)
	if errors.Is(err, errTxFinished) {
		return err
	}
	// Pinned through the commit: it checks for versions newer than the
	// start, tombstones included.
	defer t.unpin()
	if err != nil {
		return fmt.Errorf("server: transaction failed and was rolled back: %w", err)
	}
	ops, reads, vertices, counters := t.buf.freeze(t.n.pid)
	if len(ops) == 0 {
		return nil // read-only: nothing to land
	}
	// Marked whatever the outcome: a commit that could not be synced has
	// still landed, and a vertex marked for nothing is only read slower.
	defer t.n.markDirty(t.touched)
	ts, err := t.n.store.CommitTxn(t.startTS, ops, reads, vertices, counters)
	if err != nil {
		if errors.Is(err, kv.ErrConflict) {
			return fmt.Errorf("%w: %w", exec.ErrConflict, err)
		}
		return err
	}
	t.commitTS = ts
	return nil
}

// CommitTS is the timestamp a committed transaction landed at: the
// snapshot it read, if it wrote nothing (or the store is unmanaged and
// keeps its commit timestamps to itself).
func (t *LocalTx) CommitTS() uint64 {
	if t.commitTS != 0 {
		return t.commitTS
	}
	return t.startTS
}

// Rollback abandons the transaction. Nothing was written, so there is
// nothing to undo, and a statement's failure is not the rollback's.
// Rolling back a finished transaction is a no-op.
func (t *LocalTx) Rollback(ctx context.Context) error {
	if err := t.finish(false); !errors.Is(err, errTxFinished) {
		t.unpin()
	}
	return nil
}

var _ exec.TxWriter = (*LocalTx)(nil)

// live refuses work on a finished or failed transaction.
func (t *LocalTx) live() error {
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

// fail records err as the transaction's failure, if it is the first, and
// returns it. Every TxWriter method reports through here: a write that
// fails may have buffered part of itself.
func (t *LocalTx) fail(err error) error {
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

// allocate takes a fresh id from the partition's vertex counter. It is
// its own committed write, outside the transaction.
func (t *LocalTx) allocate() (uint64, error) {
	var id uint64
	err := t.n.Write(func(x *kv.Txn) error {
		var err error
		id, err = x.NextVertexID(t.n.pid)
		return err
	})
	return id, err
}

// The TxWriter methods: the rules are txWrites', over this transaction as
// its txStore. Each reports its failure through fail, which leaves the
// transaction failed: a write that fails partway may have buffered part
// of itself.

func (t *LocalTx) CreateVertex(labels []uint16, props map[uint16]exec.Value) (uint64, error) {
	vid, err := t.w.createVertex(labels, props)
	return vid, t.fail(err)
}

func (t *LocalTx) SetProp(vid uint64, prop uint16, v exec.Value) error {
	return t.fail(t.w.setProp(vid, prop, v))
}

func (t *LocalTx) RemoveProp(vid uint64, prop uint16) error { return t.fail(t.w.removeProp(vid, prop)) }

func (t *LocalTx) AddLabels(vid uint64, labels []uint16) error {
	return t.fail(t.w.addLabels(vid, labels))
}

func (t *LocalTx) RemoveLabels(vid uint64, labels []uint16) error {
	return t.fail(t.w.removeLabels(vid, labels))
}

func (t *LocalTx) CreateEdge(src, dst uint64, etype uint16, props map[uint16]exec.Value) (exec.EdgeRef, error) {
	e, err := t.w.createEdge(src, dst, etype, props)
	return e, t.fail(err)
}

func (t *LocalTx) DeleteEdge(e exec.EdgeRef) error { return t.fail(t.w.deleteEdge(e)) }

func (t *LocalTx) SetEdgeProp(e exec.EdgeRef, prop uint16, v exec.Value) error {
	return t.fail(t.w.setEdgeProp(e, prop, v))
}

func (t *LocalTx) RemoveEdgeProp(e exec.EdgeRef, prop uint16) error {
	return t.fail(t.w.setEdgeProp(e, prop, exec.Null()))
}

func (t *LocalTx) DeleteVertex(vid uint64, detach bool) error {
	return t.fail(t.w.deleteVertex(vid, detach))
}

// LocalTx is its own txStore: one partition, read through its snapshot
// and buffer.
var _ txStore = (*LocalTx)(nil)

func (t *LocalTx) get(key []byte) ([]byte, error) { return t.read.Get(key) }
func (t *LocalTx) scan(prefix []byte, fn func(k, v []byte) error) error {
	return t.read.ScanPrefix(prefix, fn)
}
func (t *LocalTx) put(key, val []byte)                { t.buf.set(key, val) }
func (t *LocalTx) del(key []byte)                     { t.buf.del(key) }
func (t *LocalTx) addCounter(key []byte, delta int64) { t.buf.add(key, delta) }
func (t *LocalTx) recordRead(key []byte)              { t.buf.recordRead(key) }
func (t *LocalTx) readVertex(_ uint32, vid uint64, labelsOnly bool) {
	if labelsOnly {
		t.buf.readLabels(vid)
	} else {
		t.buf.readVertex(vid)
	}
}
func (t *LocalTx) countedLabels(pid uint32) []uint16 { return t.buf.countedLabels(pid) }
func (t *LocalTx) route(uint64) (uint32, error)      { return t.n.pid, nil }
func (t *LocalTx) newVertex() (uint32, uint64, error) {
	vid, err := t.allocate()
	return t.n.pid, vid, err
}
func (t *LocalTx) newSeq() (uint64, error)       { return t.allocate() }
func (t *LocalTx) partitions() ([]uint32, error) { return []uint32{t.n.pid}, nil }

func (t *LocalTx) touch(vids ...uint64) {
	t.mu.Lock()
	t.touched = append(t.touched, vids...)
	t.mu.Unlock()
}

// localBuffer is a LocalTx's writes: row ops in key order (a later write
// to a key replaces an earlier one; kv.OpBuffer, so a bulk write buffers in
// O(N log N) and Range is a seek), counter deltas, and what its writes
// depend on (stub reads, deleted vertices' rows). It is the transaction's
// kv.Overlay.
type localBuffer struct {
	mu       sync.Mutex
	ops      *kv.OpBuffer
	counters map[string]int64
	reads    map[string]bool
	vertices map[uint64]bool
	labels   map[uint64]bool // labels-only vertex reads
}

func newLocalBuffer() *localBuffer {
	return &localBuffer{ops: kv.NewOpBuffer(), counters: map[string]int64{},
		reads: map[string]bool{}, vertices: map[uint64]bool{}, labels: map[uint64]bool{}}
}

func (b *localBuffer) recordRead(key []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reads[string(key)] = true
}

func (b *localBuffer) readVertex(vid uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.vertices[vid] = true
}

func (b *localBuffer) readLabels(vid uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.labels[vid] = true
}

var _ kv.Overlay = (*localBuffer)(nil)

func (b *localBuffer) set(key, val []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ops.Put(kv.Op{Key: bytes.Clone(key), Val: append([]byte{}, val...)})
}

func (b *localBuffer) del(key []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ops.Put(kv.Op{Key: bytes.Clone(key), Delete: true})
}

func (b *localBuffer) add(key []byte, delta int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.counters[string(key)] += delta
}

func (b *localBuffer) Get(key []byte) ([]byte, bool, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	op, ok := b.ops.Get(key)
	if !ok {
		return nil, false, false
	}
	return op.Val, op.Delete, true
}

func (b *localBuffer) Range(prefix []byte) []kv.Op {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ops.Range(prefix)
}

// countedLabels lists the labels whose cardinality this buffer changed.
func (b *localBuffer) countedLabels(pid uint32) []uint16 {
	prefix := kv.LabelCardinalityKey(pid, 0)
	prefix = prefix[:len(prefix)-2]
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []uint16
	for k := range b.counters {
		if kb := []byte(k); bytes.HasPrefix(kb, prefix) && len(kb) == len(prefix)+2 {
			out = append(out, binary.BigEndian.Uint16(kb[len(prefix):]))
		}
	}
	return out
}

// freeze hands the buffer to the commit: ops sorted by key, the read set
// less what the transaction writes (a written key is checked as a write),
// the deleted vertices, and the counters.
func (b *localBuffer) freeze(pid uint32) ([]kv.Op, [][]byte, []kv.VertexRead, map[string]int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ops := b.ops.All()
	var reads [][]byte
	for k := range b.reads {
		if _, written := b.ops.Get([]byte(k)); !written {
			reads = append(reads, []byte(k))
		}
	}
	sort.Slice(reads, func(i, j int) bool { return bytes.Compare(reads[i], reads[j]) < 0 })
	var vertices []kv.VertexRead
	for v := range b.vertices {
		vertices = append(vertices, kv.VertexRead{PID: pid, VID: v})
	}
	for v := range b.labels {
		if !b.vertices[v] { // a full read covers the labels
			vertices = append(vertices, kv.VertexRead{PID: pid, VID: v, LabelsOnly: true})
		}
	}
	sort.Slice(vertices, func(i, j int) bool { return vertices[i].VID < vertices[j].VID })
	return ops, reads, vertices, b.counters
}
