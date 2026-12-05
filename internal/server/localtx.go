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
	// finishing is set while finish drains open results, so a second
	// Commit or Rollback cannot start alongside it.
	finishing bool
	// failed is the first failure of a statement or a write: the
	// transaction may hold part of what failed in its buffer, so it can
	// only be rolled back (Neo4j's failed transaction).
	failed error
}

// Begin starts a write transaction.
//
// Its snapshot is not registered with a safe point, and need not be: on a
// node opened with Open nothing ever calls SetDiscardBelow (only
// Distributed advances the discard point, over the cluster's store), so no
// version under a live startTS is reclaimed. BeginTxn refuses a start below
// the discard point regardless. Task 10's cluster transaction must pin its
// startTS, as Distributed's queries do.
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
	if err := t.live(); err != nil {
		return nil, err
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
		return nil, t.fail(err)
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
	if err := t.finish(true); err != nil {
		if errors.Is(err, errTxFinished) {
			return err
		}
		return fmt.Errorf("server: transaction failed and was rolled back: %w", err)
	}
	ops, reads, vertices, counters := t.buf.freeze(t.n.pid)
	if len(ops) == 0 {
		return nil // read-only: nothing to land
	}
	if err := t.n.store.CommitTxn(t.startTS, ops, reads, vertices, counters); err != nil {
		if errors.Is(err, kv.ErrConflict) {
			return fmt.Errorf("%w: %w", exec.ErrConflict, err)
		}
		return err
	}
	t.n.markDirty(t.touched)
	return nil
}

// Rollback abandons the transaction. Nothing was written, so there is
// nothing to undo, and a statement's failure is not the rollback's.
// Rolling back a finished transaction is a no-op.
func (t *LocalTx) Rollback(ctx context.Context) error {
	_ = t.finish(false)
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

// depend requires vid to exist and records a validated read of its stub:
// the commit fails if the stub changed after the start, which is how a
// write that depends on the vertex (an edge to or from it, a property, a
// label) loses to a delete of it that committed first. It writes nothing
// of the vertex, so concurrent dependent writes -- two edges onto one
// supernode, SETs of different properties -- do not conflict. The other
// order, the dependent write committing first, is the delete's to catch:
// see deleteVertex.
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

// The TxWriter methods. Each reports its failure through fail, which
// leaves the transaction failed: a write that fails partway may have
// buffered part of itself.

func (t *LocalTx) CreateVertex(labels []uint16, props map[uint16]exec.Value) (uint64, error) {
	vid, err := t.createVertex(labels, props)
	return vid, t.fail(err)
}

func (t *LocalTx) SetProp(vid uint64, prop uint16, v exec.Value) error {
	return t.fail(t.setProp(vid, prop, v))
}

func (t *LocalTx) RemoveProp(vid uint64, prop uint16) error { return t.fail(t.removeProp(vid, prop)) }

func (t *LocalTx) AddLabels(vid uint64, labels []uint16) error {
	return t.fail(t.addLabels(vid, labels))
}

func (t *LocalTx) RemoveLabels(vid uint64, labels []uint16) error {
	return t.fail(t.removeLabels(vid, labels))
}

func (t *LocalTx) CreateEdge(src, dst uint64, etype uint16, props map[uint16]exec.Value) (exec.EdgeRef, error) {
	e, err := t.createEdge(src, dst, etype, props)
	return e, t.fail(err)
}

func (t *LocalTx) DeleteEdge(e exec.EdgeRef) error { return t.fail(t.deleteEdge(e)) }

func (t *LocalTx) SetEdgeProp(e exec.EdgeRef, prop uint16, v exec.Value) error {
	return t.fail(t.setEdgeProp(e, prop, v))
}

func (t *LocalTx) RemoveEdgeProp(e exec.EdgeRef, prop uint16) error {
	return t.fail(t.setEdgeProp(e, prop, exec.Null()))
}

func (t *LocalTx) DeleteVertex(vid uint64, detach bool) error {
	return t.fail(t.deleteVertex(vid, detach))
}

// storable refuses a value that cannot be a property.
func storable(v exec.Value) error {
	if v.Kind() == exec.KindEdge {
		return fmt.Errorf("server: a relationship cannot be stored as a property")
	}
	return nil
}

func (t *LocalTx) createVertex(labels []uint16, props map[uint16]exec.Value) (uint64, error) {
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
	// The external id first: it can refuse, and should before anything
	// of this vertex is buffered.
	if err := t.putExtIDs(vid, labels, props); err != nil {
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

// The ext-id dictionary holds (label, id) -> vid exactly for each label a
// vertex carries while its external-id property is an integer. Every write
// that changes either side keeps it so: a stale entry would make
// `MATCH (n:L {id: k})` find a vertex that was deleted, relabelled or
// renumbered, and keep the id from being used again.

// The dictionary depends on both the id property and the label rows, so
// each side records a validated read of what it consulted on the other:
// extIDOf of the id property, vertexLabels of every label row the vertex
// has at commit (a labels-only vertex read, so a label no vertex had when
// this ran is covered too). A concurrent `SET n.id` and `SET n:Q` then
// conflict instead of both landing with an entry for the old id under the
// new label.

// extIDOf is vid's integer external id, if it has one. The read is
// validated at commit. The name is registered if it is not yet, so the
// read has a key to validate: otherwise a label edit made before the
// store's first `SET n.id` would depend on nothing, and the two would both
// commit with no entry under the new label.
func (t *LocalTx) extIDOf(vid uint64) (uint64, bool, error) {
	extProp, err := t.n.cat.EnsureProp(catalog.ExternalIDProp)
	if err != nil {
		return 0, false, err
	}
	key := kv.VertexPropKey(t.n.pid, vid, extProp)
	t.buf.recordRead(key)
	v, err := t.read.Get(key)
	if errors.Is(err, kv.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	val, err := exec.DecodeValue(v)
	if err != nil {
		return 0, false, err
	}
	ext, isInt := val.AsInt()
	return uint64(ext), isInt, nil
}

// checkExtID refuses ext under label l when another vertex holds it.
func (t *LocalTx) checkExtID(l uint16, ext, vid uint64) error {
	holder, taken, err := t.read.LookupExtID(t.n.pid, l, ext)
	if err != nil {
		return err
	}
	if taken && holder != vid {
		return fmt.Errorf("server: external id %d is already used by another %s: %w",
			ext, t.n.cat.LabelName(l), ErrDuplicateExternalID)
	}
	return nil
}

// dropExtID removes vid's entry for ext under l (only vid's: the entry is
// the dictionary's, and another vertex may hold it).
func (t *LocalTx) dropExtID(l uint16, ext, vid uint64) error {
	holder, taken, err := t.read.LookupExtID(t.n.pid, l, ext)
	if err != nil {
		return err
	}
	if taken && holder == vid {
		t.buf.del(kv.ExtIDKey(t.n.pid, l, ext))
	}
	return nil
}

// vertexLabels lists the labels vid carries in the transaction's view.
// The vertex's label rows are validated at commit, so a label added or
// removed concurrently conflicts.
func (t *LocalTx) vertexLabels(vid uint64) ([]uint16, error) {
	t.buf.readLabels(vid)
	cands, err := t.labelCandidates()
	if err != nil {
		return nil, err
	}
	var out []uint16
	for _, l := range cands {
		key := kv.LabelIndexKey(t.n.pid, l, vid)
		ok, err := t.has(key)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, l)
		}
	}
	return out, nil
}

// moveExtID updates the dictionary for prop on vid becoming v (Null: being
// removed), before the property row is written. It does nothing unless
// prop is the external id. A new id another vertex holds is refused before
// anything is buffered.
func (t *LocalTx) moveExtID(vid uint64, prop uint16, v exec.Value) error {
	extProp, ok := t.n.cat.PropID(catalog.ExternalIDProp)
	if !ok || prop != extProp {
		return nil
	}
	old, hadOld, err := t.extIDOf(vid)
	if err != nil {
		return err
	}
	next, hasNext := v.AsInt()
	if hadOld && hasNext && old == uint64(next) {
		return nil
	}
	labels, err := t.vertexLabels(vid)
	if err != nil {
		return err
	}
	if hasNext {
		for _, l := range labels {
			if err := t.checkExtID(l, uint64(next), vid); err != nil {
				return err
			}
		}
	}
	for _, l := range labels {
		if hadOld {
			if err := t.dropExtID(l, old, vid); err != nil {
				return err
			}
		}
		if hasNext {
			t.buf.set(kv.ExtIDKey(t.n.pid, l, uint64(next)), binary.BigEndian.AppendUint64(nil, vid))
		}
	}
	return nil
}

func (t *LocalTx) setProp(vid uint64, prop uint16, v exec.Value) error {
	if v.IsNull() {
		return t.removeProp(vid, prop)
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
	if err := t.moveExtID(vid, prop, v); err != nil {
		return err
	}
	t.buf.set(kv.VertexPropKey(t.n.pid, vid, prop), exec.EncodeValue(v))
	return nil
}

func (t *LocalTx) removeProp(vid uint64, prop uint16) error {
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
	if err := t.moveExtID(vid, prop, exec.Null()); err != nil {
		return err
	}
	t.buf.del(key)
	return nil
}

func (t *LocalTx) addLabels(vid uint64, labels []uint16) error {
	if err := t.live(); err != nil {
		return err
	}
	if err := t.depend(vid); err != nil {
		return err
	}
	var added []uint16
	for _, l := range labels {
		ok, err := t.has(kv.LabelIndexKey(t.n.pid, l, vid))
		if err != nil {
			return err
		}
		if !ok && !slices.Contains(added, l) {
			added = append(added, l)
		}
	}
	// The external id joins each new label's dictionary, refused before
	// anything is buffered if another vertex holds it there.
	ext, hasExt, err := t.extIDOf(vid)
	if err != nil {
		return err
	}
	if hasExt {
		for _, l := range added {
			if err := t.checkExtID(l, ext, vid); err != nil {
				return err
			}
		}
	}
	for _, l := range added {
		t.buf.set(kv.LabelIndexKey(t.n.pid, l, vid), nil)
		t.buf.add(kv.LabelCardinalityKey(t.n.pid, l), 1)
		if hasExt {
			t.buf.set(kv.ExtIDKey(t.n.pid, l, ext), binary.BigEndian.AppendUint64(nil, vid))
		}
	}
	return nil
}

func (t *LocalTx) removeLabels(vid uint64, labels []uint16) error {
	if err := t.live(); err != nil {
		return err
	}
	if err := t.depend(vid); err != nil {
		return err
	}
	ext, hasExt, err := t.extIDOf(vid)
	if err != nil {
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
			if hasExt {
				if err := t.dropExtID(l, ext, vid); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (t *LocalTx) createEdge(src, dst uint64, etype uint16, props map[uint16]exec.Value) (exec.EdgeRef, error) {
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

func (t *LocalTx) deleteEdge(e exec.EdgeRef) error {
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

// setEdgeProp sets (Null: removes) one property of an edge. The
// properties live in the edge's adjacency-out row, which is rewritten
// whole, so two writes to one edge, or a write and a delete of it, share a
// written key and the first committer wins. A removal that finds nothing
// to remove writes nothing, but still requires the edge to exist at
// commit, through a validated read of the row.
func (t *LocalTx) setEdgeProp(e exec.EdgeRef, prop uint16, v exec.Value) error {
	if err := t.live(); err != nil {
		return err
	}
	if err := storable(v); err != nil {
		return err
	}
	out := kv.AdjOutKey(t.n.pid, e.Src, e.EType, e.Dst, e.Seq)
	row, err := t.read.Get(out)
	if errors.Is(err, kv.ErrNotFound) {
		return fmt.Errorf("%w: %d->%d", exec.ErrNoEdge, e.Src, e.Dst)
	}
	if err != nil {
		return err
	}
	t.buf.recordRead(out)
	props, err := exec.DecodePropMap(row)
	if err != nil {
		return err
	}
	if _, had := props[prop]; v.IsNull() && !had {
		return nil
	}
	if v.IsNull() {
		delete(props, prop)
	} else {
		props[prop] = v
	}
	t.buf.set(out, exec.EncodePropMap(props))
	t.touch(e.Src, e.Dst)
	return nil
}

func (t *LocalTx) deleteVertex(vid uint64, detach bool) error {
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
	// Every row the vertex owns is validated at commit, not only the ones
	// seen here: a concurrent transaction that added an edge, property or
	// label to it and committed first wrote rows this delete never saw.
	t.buf.readVertex(vid)
	for _, e := range edges {
		if err := t.deleteEdge(e); err != nil {
			return err
		}
	}
	labels, err := t.labelCandidates()
	if err != nil {
		return err
	}
	if err := t.removeLabels(vid, labels); err != nil {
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
