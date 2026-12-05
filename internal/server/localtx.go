package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"

	"triegraph/internal/bolt"
	"triegraph/internal/catalog"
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
	n       *Node
	startTS uint64
	read    *kv.Txn
	buf     *localBuffer

	mu      sync.Mutex
	results []*opResult
	touched []uint64
	done    bool
}

// Begin starts a write transaction.
func (n *Node) Begin(ctx context.Context) (*LocalTx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	x, ts, err := n.store.BeginTxn()
	if err != nil {
		return nil, err
	}
	buf := newLocalBuffer()
	x.SetOverlay(buf)
	return &LocalTx{n: n, startTS: ts, read: x, buf: buf}, nil
}

// StartTS is the snapshot every read of the transaction is made at.
func (t *LocalTx) StartTS() uint64 { return t.startTS }

var errTxFinished = errors.New("server: transaction already finished")

// Run executes one statement inside the transaction.
func (t *LocalTx) Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error) {
	t.mu.Lock()
	done := t.done
	t.mu.Unlock()
	if done {
		return nil, errTxFinished
	}
	n := t.n
	lp, lit, err := n.plan(query)
	if err != nil {
		return nil, err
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
	op, err := plan.Compile(lp, plan.Env{
		Cursors: src,
		Props:   props,
		Labels:  exec.NewKVLabelSource(t.read, n.pid),
		Txn:     t.read, PID: n.pid, Params: merged, Cat: rd,
		Procedures: NewProcedureRunner(n, nil),
		Writer:     t,
		Ensure:     n.cat,
		Ctx:        ctx,
	})
	if rerr := rd.Err(); rerr != nil {
		err = rerr
	}
	if err != nil {
		src.Close()
		return nil, err
	}
	// txn is nil: the read transaction is the LocalTx's, and outlives
	// every result it runs.
	res := &opResult{op: op, src: src, cols: plan.Columns(lp), ctx: ctx, rel: relationshipOf(props, rd)}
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
	if t.done {
		t.mu.Unlock()
		return errTxFinished
	}
	t.done = true
	results := t.results
	t.results = nil
	t.mu.Unlock()
	var first error
	for _, r := range results {
		if drain && !r.done {
			for r.Next() {
			}
			if err := r.Err(); err != nil && first == nil {
				first = err
			}
		}
		r.Close()
	}
	t.read.Discard()
	return first
}

// Commit lands the transaction. A conflict returns an error matching
// exec.ErrConflict, and nothing was written.
func (t *LocalTx) Commit(ctx context.Context) error {
	if err := t.finish(true); err != nil {
		return err
	}
	ops, reads, counters := t.buf.freeze()
	if len(ops) == 0 {
		return nil // read-only: nothing to land
	}
	if err := t.n.store.CommitTxn(t.startTS, ops, reads, counters); err != nil {
		if errors.Is(err, kv.ErrConflict) {
			return fmt.Errorf("%w: %w", exec.ErrConflict, err)
		}
		return err
	}
	t.n.markDirty(t.touched)
	return nil
}

// Rollback abandons the transaction. Nothing was written, so there is
// nothing to undo. Rolling back a finished transaction is a no-op.
func (t *LocalTx) Rollback(ctx context.Context) error {
	if err := t.finish(false); err != nil && !errors.Is(err, errTxFinished) {
		return err
	}
	return nil
}

var _ exec.TxWriter = (*LocalTx)(nil)

// live refuses a write to a finished transaction.
func (t *LocalTx) live() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errTxFinished
	}
	return nil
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

// exists reports whether vid is a vertex in the transaction's view.
func (t *LocalTx) exists(vid uint64) (bool, error) {
	_, err := t.read.Get(kv.VertexStubKey(t.n.pid, vid))
	switch {
	case errors.Is(err, kv.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// depend requires vid to exist and records the dependency, so a
// concurrent delete of it and this write cannot both commit.
func (t *LocalTx) depend(vid uint64) error {
	ok, err := t.exists(vid)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: %d", exec.ErrNoVertex, vid)
	}
	t.buf.recordRead(kv.VertexStubKey(t.n.pid, vid))
	return nil
}

func (t *LocalTx) has(key []byte) (bool, error) {
	_, err := t.read.Get(key)
	switch {
	case errors.Is(err, kv.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// storable refuses a value that cannot be a property.
func storable(v exec.Value) error {
	if v.Kind() == exec.KindEdge {
		return fmt.Errorf("server: a relationship cannot be stored as a property")
	}
	return nil
}

func (t *LocalTx) CreateVertex(labels []uint16, props map[uint16]exec.Value) (uint64, error) {
	if err := t.live(); err != nil {
		return 0, err
	}
	for _, v := range props {
		if err := storable(v); err != nil {
			return 0, err
		}
	}
	pid := t.n.pid
	vid, err := t.allocate()
	if err != nil {
		return 0, err
	}
	t.buf.set(kv.VertexStubKey(pid, vid), nil)
	seen := map[uint16]bool{}
	for _, l := range labels {
		if seen[l] {
			continue
		}
		seen[l] = true
		t.buf.set(kv.LabelIndexKey(pid, l, vid), nil)
		t.buf.add(kv.LabelCardinalityKey(pid, l), 1)
	}
	if err := t.putExtIDs(vid, labels, props); err != nil {
		return 0, err
	}
	for p, v := range props {
		if !v.IsNull() {
			t.buf.set(kv.VertexPropKey(pid, vid, p), exec.EncodeValue(v))
		}
	}
	return vid, nil
}

// putExtIDs records an integer external id in the ext-id dictionary under
// each label, as every writer that stores it must (see writer.VertexValue):
// the planner seeks `v.id = k` there instead of scanning.
func (t *LocalTx) putExtIDs(vid uint64, labels []uint16, props map[uint16]exec.Value) error {
	extProp, ok := t.n.cat.PropID(catalog.ExternalIDProp)
	if !ok {
		return nil
	}
	ext, isInt := props[extProp].AsInt()
	if !isInt {
		return nil
	}
	for _, l := range labels {
		_, taken, err := t.read.LookupExtID(t.n.pid, l, uint64(ext))
		if err != nil {
			return err
		}
		if taken {
			return fmt.Errorf("server: external id %d is already used by another %s: %w",
				ext, t.n.cat.LabelName(l), ErrDuplicateExternalID)
		}
		t.buf.set(kv.ExtIDKey(t.n.pid, l, uint64(ext)), binary.BigEndian.AppendUint64(nil, vid))
	}
	return nil
}

func (t *LocalTx) SetProp(vid uint64, prop uint16, v exec.Value) error {
	if v.IsNull() {
		return t.RemoveProp(vid, prop)
	}
	if err := t.live(); err != nil {
		return err
	}
	if err := storable(v); err != nil {
		return err
	}
	if err := t.depend(vid); err != nil {
		return err
	}
	t.buf.set(kv.VertexPropKey(t.n.pid, vid, prop), exec.EncodeValue(v))
	return nil
}

func (t *LocalTx) RemoveProp(vid uint64, prop uint16) error {
	if err := t.live(); err != nil {
		return err
	}
	if err := t.depend(vid); err != nil {
		return err
	}
	key := kv.VertexPropKey(t.n.pid, vid, prop)
	if ok, err := t.has(key); err != nil || !ok {
		return err
	}
	t.buf.del(key)
	return nil
}

func (t *LocalTx) AddLabels(vid uint64, labels []uint16) error {
	if err := t.live(); err != nil {
		return err
	}
	if err := t.depend(vid); err != nil {
		return err
	}
	for _, l := range labels {
		key := kv.LabelIndexKey(t.n.pid, l, vid)
		ok, err := t.has(key)
		if err != nil {
			return err
		}
		if !ok {
			t.buf.set(key, nil)
			t.buf.add(kv.LabelCardinalityKey(t.n.pid, l), 1)
		}
	}
	return nil
}

func (t *LocalTx) RemoveLabels(vid uint64, labels []uint16) error {
	if err := t.live(); err != nil {
		return err
	}
	if err := t.depend(vid); err != nil {
		return err
	}
	for _, l := range labels {
		key := kv.LabelIndexKey(t.n.pid, l, vid)
		ok, err := t.has(key)
		if err != nil {
			return err
		}
		if ok {
			t.buf.del(key)
			t.buf.add(kv.LabelCardinalityKey(t.n.pid, l), -1)
		}
	}
	return nil
}

func (t *LocalTx) CreateEdge(src, dst uint64, etype uint16, props map[uint16]exec.Value) (exec.EdgeRef, error) {
	if err := t.live(); err != nil {
		return exec.EdgeRef{}, err
	}
	for _, v := range props {
		if err := storable(v); err != nil {
			return exec.EdgeRef{}, err
		}
	}
	if err := t.depend(src); err != nil {
		return exec.EdgeRef{}, err
	}
	if err := t.depend(dst); err != nil {
		return exec.EdgeRef{}, err
	}
	seq, err := t.allocate()
	if err != nil {
		return exec.EdgeRef{}, err
	}
	pid := t.n.pid
	t.buf.set(kv.AdjOutKey(pid, src, etype, dst, seq), exec.EncodePropMap(props))
	t.buf.set(kv.AdjInKey(pid, dst, etype, src, seq), nil)
	t.buf.add(kv.EdgeTypeCountKey(pid, etype), 1)
	t.touch(src, dst)
	return exec.EdgeRef{Src: src, Dst: dst, EType: etype, Seq: seq}, nil
}

func (t *LocalTx) DeleteEdge(e exec.EdgeRef) error {
	if err := t.live(); err != nil {
		return err
	}
	pid := t.n.pid
	out := kv.AdjOutKey(pid, e.Src, e.EType, e.Dst, e.Seq)
	ok, err := t.has(out)
	if err != nil || !ok {
		return err // already gone: idempotent, like kv.DeleteEdgeOut
	}
	t.buf.del(out)
	t.buf.del(kv.AdjInKey(pid, e.Dst, e.EType, e.Src, e.Seq))
	t.buf.add(kv.EdgeTypeCountKey(pid, e.EType), -1)
	t.touch(e.Src, e.Dst)
	return nil
}

func (t *LocalTx) DeleteVertex(vid uint64, detach bool) error {
	if err := t.live(); err != nil {
		return err
	}
	pid := t.n.pid
	if ok, err := t.exists(vid); err != nil || !ok {
		return err // deleting what is not there is a no-op, as in Neo4j
	}
	var edges []exec.EdgeRef
	if err := t.read.VertexEdges(pid, vid, func(out bool, et uint16, other, seq uint64) error {
		if out {
			edges = append(edges, exec.EdgeRef{Src: vid, Dst: other, EType: et, Seq: seq})
		} else {
			edges = append(edges, exec.EdgeRef{Src: other, Dst: vid, EType: et, Seq: seq})
		}
		return nil
	}); err != nil {
		return err
	}
	if len(edges) > 0 && !detach {
		return exec.ErrVertexHasEdges
	}
	for _, e := range edges {
		if err := t.DeleteEdge(e); err != nil {
			return err
		}
	}
	labels, err := t.labelCandidates()
	if err != nil {
		return err
	}
	if err := t.RemoveLabels(vid, labels); err != nil {
		return err
	}
	var props [][]byte
	prefix := binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(pid, kv.TagVertexProp), vid)
	if err := t.read.ScanPrefix(prefix, func(k, _ []byte) error {
		props = append(props, k)
		return nil
	}); err != nil {
		return err
	}
	for _, k := range props {
		t.buf.del(k)
	}
	t.buf.del(kv.VertexStubKey(pid, vid))
	return nil
}

// labelCandidates is every label some vertex of the partition may carry
// in this transaction's view: those with a stored cardinality, and those
// this transaction has counted. A vertex's labels are not keyed by
// vertex, so deleting one checks each.
func (t *LocalTx) labelCandidates() ([]uint16, error) {
	set := map[uint16]bool{}
	if err := t.read.ForEachLabelCount(t.n.pid, func(l uint16, _ uint64) error {
		set[l] = true
		return nil
	}); err != nil {
		return nil, err
	}
	for _, l := range t.buf.countedLabels(t.n.pid) {
		set[l] = true
	}
	out := make([]uint16, 0, len(set))
	for l := range set {
		out = append(out, l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (t *LocalTx) touch(vids ...uint64) {
	t.mu.Lock()
	t.touched = append(t.touched, vids...)
	t.mu.Unlock()
}

// localBuffer is a LocalTx's writes: row ops by key (a later write to a
// key replaces an earlier one), counter deltas, and the keys its writes
// depend on. It is the transaction's kv.Overlay.
type localBuffer struct {
	mu       sync.Mutex
	ops      map[string]kv.Op
	counters map[string]int64
	reads    map[string]bool
}

func newLocalBuffer() *localBuffer {
	return &localBuffer{ops: map[string]kv.Op{}, counters: map[string]int64{}, reads: map[string]bool{}}
}

var _ kv.Overlay = (*localBuffer)(nil)

func (b *localBuffer) set(key, val []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ops[string(key)] = kv.Op{Key: bytes.Clone(key), Val: append([]byte{}, val...)}
}

func (b *localBuffer) del(key []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ops[string(key)] = kv.Op{Key: bytes.Clone(key), Delete: true}
}

func (b *localBuffer) add(key []byte, delta int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.counters[string(key)] += delta
}

func (b *localBuffer) recordRead(key []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reads[string(key)] = true
}

func (b *localBuffer) Get(key []byte) ([]byte, bool, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	op, ok := b.ops[string(key)]
	if !ok {
		return nil, false, false
	}
	return op.Val, op.Delete, true
}

func (b *localBuffer) Range(prefix []byte) []kv.Op {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []kv.Op
	for _, op := range b.ops {
		if bytes.HasPrefix(op.Key, prefix) {
			out = append(out, op)
		}
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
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
// less what the transaction writes anyway, and the counters.
func (b *localBuffer) freeze() ([]kv.Op, [][]byte, map[string]int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ops := make([]kv.Op, 0, len(b.ops))
	for _, op := range b.ops {
		ops = append(ops, op)
	}
	sort.Slice(ops, func(i, j int) bool { return bytes.Compare(ops[i].Key, ops[j].Key) < 0 })
	var reads [][]byte
	for k := range b.reads {
		if _, written := b.ops[k]; !written {
			reads = append(reads, []byte(k))
		}
	}
	sort.Slice(reads, func(i, j int) bool { return bytes.Compare(reads[i], reads[j]) < 0 })
	return ops, reads, b.counters
}
