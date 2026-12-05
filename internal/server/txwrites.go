package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// txStore is what the write rules (txWrites) need from a write
// transaction: its view of the graph -- a snapshot with its own writes laid
// over it -- read by full key, its buffer, the reads its writes depend on,
// and where each vertex lives. The single-node LocalTx implements it over
// one partition, ClusterTx over every partition of the cluster.
type txStore interface {
	// get reads key in the transaction's view: kv.ErrNotFound when absent.
	get(key []byte) ([]byte, error)
	// scan calls fn for each row under prefix in the view, in key order.
	scan(prefix []byte, fn func(k, v []byte) error) error
	put(key, val []byte)
	del(key []byte)
	// addCounter buffers a commutative statistics delta, never checked.
	addCounter(key []byte, delta int64)
	// recordRead notes a key the writes depend on: the commit fails if it
	// changed after the start.
	recordRead(key []byte)
	// readVertex notes a vertex whose rows the writes depend on: every row
	// it owns, or with labelsOnly its label-index rows (see kv.VertexRead).
	readVertex(pid uint32, vid uint64, labelsOnly bool)
	// countedLabels lists the labels whose cardinality on pid this
	// transaction changed.
	countedLabels(pid uint32) []uint16
	// route names the partition that owns vid.
	route(vid uint64) (uint32, error)
	// newVertex allocates the id of a vertex this transaction creates, in
	// the partition it will live in, outside the transaction (an abort
	// leaves a gap). newSeq does the same for an edge's sequence number.
	newVertex() (pid uint32, vid uint64, err error)
	newSeq() (uint64, error)
	// partitions lists every partition, whose ext-id dictionaries a
	// duplicate check reads.
	partitions() ([]uint32, error)
	// touch notes vertices whose adjacency changed.
	touch(vids ...uint64)
}

// txWrites is the exec.TxWriter rules shared by every write transaction:
// which rows each write puts, deletes and counts, and what it must read and
// validate for the commit to be first-committer-wins without leaving a row
// dangling. The transaction supplies the storage (txStore) and the
// liveness check.
type txWrites struct {
	s    txStore
	cat  *catalog.KV
	live func() error
}

// depend requires vid to exist and records a validated read of its stub:
// the commit fails if the stub changed after the start, which is how a
// write that depends on the vertex (an edge to or from it, a property, a
// label) loses to a delete of it that committed first. It writes nothing
// of the vertex, so concurrent dependent writes -- two edges onto one
// supernode, SETs of different properties -- do not conflict. The other
// order, the dependent write committing first, is the delete's to catch:
// see deleteVertex.
func (w *txWrites) depend(vid uint64) error {
	pid, err := w.s.route(vid)
	if err != nil {
		return err
	}
	stub := kv.VertexStubKey(pid, vid)
	ok, err := w.has(stub)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: %d", exec.ErrNoVertex, vid)
	}
	w.s.recordRead(stub)
	return nil
}

func (w *txWrites) has(key []byte) (bool, error) {
	_, err := w.s.get(key)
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

func (w *txWrites) createVertex(labels []uint16, props map[uint16]exec.Value) (uint64, error) {
	if err := w.live(); err != nil {
		return 0, err
	}
	for _, v := range props {
		if err := storable(v); err != nil {
			return 0, err
		}
	}
	pid, vid, err := w.s.newVertex()
	if err != nil {
		return 0, err
	}
	// The external id first: it can refuse, and should before anything
	// of this vertex is buffered.
	if err := w.putExtIDs(pid, vid, labels, props); err != nil {
		return 0, err
	}
	w.s.put(kv.VertexStubKey(pid, vid), nil)
	seen := map[uint16]bool{}
	for _, l := range labels {
		if seen[l] {
			continue
		}
		seen[l] = true
		w.s.put(kv.LabelIndexKey(pid, l, vid), nil)
		w.s.addCounter(kv.LabelCardinalityKey(pid, l), 1)
	}
	for p, v := range props {
		if !v.IsNull() {
			w.s.put(kv.VertexPropKey(pid, vid, p), exec.EncodeValue(v))
		}
	}
	return vid, nil
}

// putExtIDs records an integer external id in the ext-id dictionary under
// each label, as every writer that stores it must (see writer.VertexValue):
// the planner seeks `v.id = k` there instead of scanning.
func (w *txWrites) putExtIDs(pid uint32, vid uint64, labels []uint16, props map[uint16]exec.Value) error {
	extProp, ok := w.cat.PropID(catalog.ExternalIDProp)
	if !ok {
		return nil
	}
	ext, isInt := props[extProp].AsInt()
	if !isInt {
		return nil
	}
	for _, l := range labels {
		if err := w.checkExtID(l, uint64(ext), vid); err != nil {
			return err
		}
		w.s.put(kv.ExtIDKey(pid, l, uint64(ext)), binary.BigEndian.AppendUint64(nil, vid))
	}
	return nil
}

// The ext-id dictionary holds (label, id) -> vid exactly for each label a
// vertex carries while its external-id property is an integer. Each entry
// lives in its vertex's partition. Every write that changes either side
// keeps it so: a stale entry would make `MATCH (n:L {id: k})` find a vertex
// that was deleted, relabelled or renumbered, and keep the id from being
// used again.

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
func (w *txWrites) extIDOf(vid uint64) (uint64, bool, error) {
	pid, err := w.s.route(vid)
	if err != nil {
		return 0, false, err
	}
	extProp, err := w.cat.EnsureProp(catalog.ExternalIDProp)
	if err != nil {
		return 0, false, err
	}
	key := kv.VertexPropKey(pid, vid, extProp)
	w.s.recordRead(key)
	v, err := w.s.get(key)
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

// lookupExtID reads ext's holder under label l in pid's dictionary.
func (w *txWrites) lookupExtID(pid uint32, l uint16, ext uint64) (uint64, bool, error) {
	v, err := w.s.get(kv.ExtIDKey(pid, l, ext))
	switch {
	case errors.Is(err, kv.ErrNotFound):
		return 0, false, nil
	case err != nil:
		return 0, false, err
	case len(v) != 8:
		return 0, false, fmt.Errorf("server: ext-id entry is %d bytes, want 8", len(v))
	}
	return binary.BigEndian.Uint64(v), true, nil
}

// checkExtID refuses ext under label l when another vertex holds it, in
// any partition's dictionary. Each entry it read is recorded, and the
// commit validates every recorded read only once all of the transaction's
// write locks are in place (txn.DirectTxn.Commit): of two transactions that
// give one id to two vertices -- in one partition or in two -- the later
// validator meets the other's lock or commit, so they do not both commit.
func (w *txWrites) checkExtID(l uint16, ext, vid uint64) error {
	pids, err := w.s.partitions()
	if err != nil {
		return err
	}
	for _, pid := range pids {
		w.s.recordRead(kv.ExtIDKey(pid, l, ext))
		holder, taken, err := w.lookupExtID(pid, l, ext)
		if err != nil {
			return err
		}
		if taken && holder != vid {
			return fmt.Errorf("server: external id %d is already used by another %s: %w",
				ext, w.cat.LabelName(l), ErrDuplicateExternalID)
		}
	}
	return nil
}

// dropExtID removes vid's entry for ext under l (only vid's: the entry is
// the dictionary's, and another vertex may hold it).
func (w *txWrites) dropExtID(pid uint32, l uint16, ext, vid uint64) error {
	holder, taken, err := w.lookupExtID(pid, l, ext)
	if err != nil {
		return err
	}
	if taken && holder == vid {
		w.s.del(kv.ExtIDKey(pid, l, ext))
	}
	return nil
}

// vertexLabels lists the labels vid carries in the transaction's view.
// The vertex's label rows are validated at commit, so a label added or
// removed concurrently conflicts.
func (w *txWrites) vertexLabels(pid uint32, vid uint64) ([]uint16, error) {
	w.s.readVertex(pid, vid, true)
	cands, err := w.labelCandidates(pid)
	if err != nil {
		return nil, err
	}
	var out []uint16
	for _, l := range cands {
		ok, err := w.has(kv.LabelIndexKey(pid, l, vid))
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
func (w *txWrites) moveExtID(pid uint32, vid uint64, prop uint16, v exec.Value) error {
	extProp, ok := w.cat.PropID(catalog.ExternalIDProp)
	if !ok || prop != extProp {
		return nil
	}
	old, hadOld, err := w.extIDOf(vid)
	if err != nil {
		return err
	}
	next, hasNext := v.AsInt()
	if hadOld && hasNext && old == uint64(next) {
		return nil
	}
	labels, err := w.vertexLabels(pid, vid)
	if err != nil {
		return err
	}
	if hasNext {
		for _, l := range labels {
			if err := w.checkExtID(l, uint64(next), vid); err != nil {
				return err
			}
		}
	}
	for _, l := range labels {
		if hadOld {
			if err := w.dropExtID(pid, l, old, vid); err != nil {
				return err
			}
		}
		if hasNext {
			w.s.put(kv.ExtIDKey(pid, l, uint64(next)), binary.BigEndian.AppendUint64(nil, vid))
		}
	}
	return nil
}

func (w *txWrites) setProp(vid uint64, prop uint16, v exec.Value) error {
	if v.IsNull() {
		return w.removeProp(vid, prop)
	}
	if err := w.live(); err != nil {
		return err
	}
	if err := storable(v); err != nil {
		return err
	}
	if err := w.depend(vid); err != nil {
		return err
	}
	pid, err := w.s.route(vid)
	if err != nil {
		return err
	}
	if err := w.moveExtID(pid, vid, prop, v); err != nil {
		return err
	}
	w.s.put(kv.VertexPropKey(pid, vid, prop), exec.EncodeValue(v))
	return nil
}

func (w *txWrites) removeProp(vid uint64, prop uint16) error {
	if err := w.live(); err != nil {
		return err
	}
	if err := w.depend(vid); err != nil {
		return err
	}
	pid, err := w.s.route(vid)
	if err != nil {
		return err
	}
	key := kv.VertexPropKey(pid, vid, prop)
	if ok, err := w.has(key); err != nil || !ok {
		return err
	}
	if err := w.moveExtID(pid, vid, prop, exec.Null()); err != nil {
		return err
	}
	w.s.del(key)
	return nil
}

func (w *txWrites) addLabels(vid uint64, labels []uint16) error {
	if err := w.live(); err != nil {
		return err
	}
	if err := w.depend(vid); err != nil {
		return err
	}
	pid, err := w.s.route(vid)
	if err != nil {
		return err
	}
	var added []uint16
	for _, l := range labels {
		ok, err := w.has(kv.LabelIndexKey(pid, l, vid))
		if err != nil {
			return err
		}
		if !ok && !slices.Contains(added, l) {
			added = append(added, l)
		}
	}
	// The external id joins each new label's dictionary, refused before
	// anything is buffered if another vertex holds it there.
	ext, hasExt, err := w.extIDOf(vid)
	if err != nil {
		return err
	}
	if hasExt {
		for _, l := range added {
			if err := w.checkExtID(l, ext, vid); err != nil {
				return err
			}
		}
	}
	for _, l := range added {
		w.s.put(kv.LabelIndexKey(pid, l, vid), nil)
		w.s.addCounter(kv.LabelCardinalityKey(pid, l), 1)
		if hasExt {
			w.s.put(kv.ExtIDKey(pid, l, ext), binary.BigEndian.AppendUint64(nil, vid))
		}
	}
	return nil
}

func (w *txWrites) removeLabels(vid uint64, labels []uint16) error {
	if err := w.live(); err != nil {
		return err
	}
	if err := w.depend(vid); err != nil {
		return err
	}
	pid, err := w.s.route(vid)
	if err != nil {
		return err
	}
	ext, hasExt, err := w.extIDOf(vid)
	if err != nil {
		return err
	}
	for _, l := range labels {
		key := kv.LabelIndexKey(pid, l, vid)
		ok, err := w.has(key)
		if err != nil {
			return err
		}
		if ok {
			w.s.del(key)
			w.s.addCounter(kv.LabelCardinalityKey(pid, l), -1)
			if hasExt {
				if err := w.dropExtID(pid, l, ext, vid); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// createEdge writes the edge's two halves, each in the partition of the
// vertex that holds it: the out-half (with the properties and the type
// count) with src, the in-half with dst.
func (w *txWrites) createEdge(src, dst uint64, etype uint16, props map[uint16]exec.Value) (exec.EdgeRef, error) {
	if err := w.live(); err != nil {
		return exec.EdgeRef{}, err
	}
	for _, v := range props {
		if err := storable(v); err != nil {
			return exec.EdgeRef{}, err
		}
	}
	if err := w.depend(src); err != nil {
		return exec.EdgeRef{}, err
	}
	if err := w.depend(dst); err != nil {
		return exec.EdgeRef{}, err
	}
	spid, err := w.s.route(src)
	if err != nil {
		return exec.EdgeRef{}, err
	}
	dpid, err := w.s.route(dst)
	if err != nil {
		return exec.EdgeRef{}, err
	}
	seq, err := w.s.newSeq()
	if err != nil {
		return exec.EdgeRef{}, err
	}
	w.s.put(kv.AdjOutKey(spid, src, etype, dst, seq), exec.EncodePropMap(props))
	w.s.put(kv.AdjInKey(dpid, dst, etype, src, seq), nil)
	w.s.addCounter(kv.EdgeTypeCountKey(spid, etype), 1)
	w.s.touch(src, dst)
	return exec.EdgeRef{Src: src, Dst: dst, EType: etype, Seq: seq}, nil
}

func (w *txWrites) deleteEdge(e exec.EdgeRef) error {
	if err := w.live(); err != nil {
		return err
	}
	spid, err := w.s.route(e.Src)
	if err != nil {
		return err
	}
	dpid, err := w.s.route(e.Dst)
	if err != nil {
		return err
	}
	out := kv.AdjOutKey(spid, e.Src, e.EType, e.Dst, e.Seq)
	ok, err := w.has(out)
	if err != nil || !ok {
		return err // already gone: idempotent, like kv.DeleteEdgeOut
	}
	w.s.del(out)
	w.s.del(kv.AdjInKey(dpid, e.Dst, e.EType, e.Src, e.Seq))
	w.s.addCounter(kv.EdgeTypeCountKey(spid, e.EType), -1)
	w.s.touch(e.Src, e.Dst)
	return nil
}

// setEdgeProp sets (Null: removes) one property of an edge. The
// properties live in the edge's adjacency-out row, which is rewritten
// whole, so two writes to one edge, or a write and a delete of it, share a
// written key and the first committer wins. A removal that finds nothing
// to remove writes nothing, but still requires the edge to exist at
// commit, through a validated read of the row.
func (w *txWrites) setEdgeProp(e exec.EdgeRef, prop uint16, v exec.Value) error {
	if err := w.live(); err != nil {
		return err
	}
	if err := storable(v); err != nil {
		return err
	}
	spid, err := w.s.route(e.Src)
	if err != nil {
		return err
	}
	out := kv.AdjOutKey(spid, e.Src, e.EType, e.Dst, e.Seq)
	row, err := w.s.get(out)
	if errors.Is(err, kv.ErrNotFound) {
		return fmt.Errorf("%w: %d->%d", exec.ErrNoEdge, e.Src, e.Dst)
	}
	if err != nil {
		return err
	}
	w.s.recordRead(out)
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
	w.s.put(out, exec.EncodePropMap(props))
	w.s.touch(e.Src, e.Dst)
	return nil
}

func (w *txWrites) deleteVertex(vid uint64, detach bool) error {
	if err := w.live(); err != nil {
		return err
	}
	pid, err := w.s.route(vid)
	if err != nil {
		return err
	}
	if ok, err := w.has(kv.VertexStubKey(pid, vid)); err != nil || !ok {
		return err // deleting what is not there is a no-op, as in Neo4j
	}
	edges, err := w.vertexEdges(pid, vid)
	if err != nil {
		return err
	}
	if len(edges) > 0 && !detach {
		return exec.ErrVertexHasEdges
	}
	// Every row the vertex owns is validated at commit, not only the ones
	// seen here: a concurrent transaction that added an edge, property or
	// label to it and committed first wrote rows this delete never saw.
	w.s.readVertex(pid, vid, false)
	for _, e := range edges {
		if err := w.deleteEdge(e); err != nil {
			return err
		}
	}
	labels, err := w.labelCandidates(pid)
	if err != nil {
		return err
	}
	if err := w.removeLabels(vid, labels); err != nil {
		return err
	}
	var props [][]byte
	prefix := binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(pid, kv.TagVertexProp), vid)
	if err := w.s.scan(prefix, func(k, _ []byte) error {
		props = append(props, k)
		return nil
	}); err != nil {
		return err
	}
	for _, k := range props {
		w.s.del(k)
	}
	w.s.del(kv.VertexStubKey(pid, vid))
	return nil
}

// vertexEdges lists every edge vid has, out and in, from the halves its
// own partition holds.
func (w *txWrites) vertexEdges(pid uint32, vid uint64) ([]exec.EdgeRef, error) {
	var edges []exec.EdgeRef
	for _, tag := range []kv.Tag{kv.TagAdjOut, kv.TagAdjIn} {
		prefix := binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(pid, tag), vid)
		if err := w.s.scan(prefix, func(k, _ []byte) error {
			if len(k) != kv.AdjKeyLen {
				return fmt.Errorf("server: adjacency key is %d bytes, want %d", len(k), kv.AdjKeyLen)
			}
			// ParseAdjKey returns an in-row's endpoints in edge order too.
			_, _, src, et, dst, seq := kv.ParseAdjKey(k)
			edges = append(edges, exec.EdgeRef{Src: src, Dst: dst, EType: et, Seq: seq})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return edges, nil
}

// labelCandidates is every label some vertex of pid may carry in this
// transaction's view: those with a stored cardinality, and those this
// transaction has counted. A vertex's labels are not keyed by vertex, so
// deleting one checks each.
func (w *txWrites) labelCandidates(pid uint32) ([]uint16, error) {
	set := map[uint16]bool{}
	prefix := make([]byte, kv.HdrLen+2)
	kv.PutStatsHdr(prefix, pid, 2) // the label-cardinality counters
	if err := w.s.scan(prefix, func(k, _ []byte) error {
		if len(k) != len(prefix)+2 {
			return fmt.Errorf("server: label counter key is %d bytes, want %d", len(k), len(prefix)+2)
		}
		set[binary.BigEndian.Uint16(k[len(prefix):])] = true
		return nil
	}); err != nil {
		return nil, err
	}
	for _, l := range w.s.countedLabels(pid) {
		set[l] = true
	}
	out := make([]uint16, 0, len(set))
	for l := range set {
		out = append(out, l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}
