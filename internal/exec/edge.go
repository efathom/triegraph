package exec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"triegraph/internal/kv"
)

// EdgeRef is one relationship's identity: the key of its forward
// adjacency row. Two parallel edges between one pair differ in Seq.
type EdgeRef struct {
	Src, Dst uint64
	EType    uint16
	Seq      uint64
}

// edgeLen is the size of an EdgeRef packed into Value.str.
const edgeLen = 8 + 8 + 2 + 8

// Edge makes a relationship value. The identity rides in Value.str as
// fixed-width big-endian fields, so Compare (bytewise on str) orders edges
// by (src, dst, type, seq) and GroupKey needs no special case.
func Edge(e EdgeRef) Value {
	b := make([]byte, 0, edgeLen)
	b = binary.BigEndian.AppendUint64(b, e.Src)
	b = binary.BigEndian.AppendUint64(b, e.Dst)
	b = binary.BigEndian.AppendUint16(b, e.EType)
	b = binary.BigEndian.AppendUint64(b, e.Seq)
	return Value{kind: KindEdge, str: string(b)}
}

// AsEdge reports the relationship's identity, or false if v is not one.
func (v Value) AsEdge() (EdgeRef, bool) {
	if v.kind != KindEdge || len(v.str) != edgeLen {
		return EdgeRef{}, false
	}
	b := []byte(v.str)
	return EdgeRef{
		Src:   binary.BigEndian.Uint64(b[0:]),
		Dst:   binary.BigEndian.Uint64(b[8:]),
		EType: binary.BigEndian.Uint16(b[16:]),
		Seq:   binary.BigEndian.Uint64(b[18:]),
	}, true
}

// propMapVersion leads an encoded property map, so the format can change
// without guessing. An EMPTY row is the other valid form: every edge
// written before edges had properties carries no bytes, and it means "no
// properties".
const propMapVersion = 1

// EncodePropMap serialises a property map for an edge row:
// | version:1 | (prop:2 | len:4 | EncodeValue)* | in ascending prop order,
// so equal maps encode to equal bytes. Null values are left out — a
// property set to null does not exist — and a map with nothing left
// encodes to no bytes at all, the same as an edge without properties.
func EncodePropMap(m map[uint16]Value) []byte {
	keys := make([]uint16, 0, len(m))
	for k, v := range m {
		if !v.IsNull() {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	b := []byte{propMapVersion}
	for _, k := range keys {
		enc := EncodeValue(m[k])
		b = binary.BigEndian.AppendUint16(b, k)
		b = binary.BigEndian.AppendUint32(b, uint32(len(enc)))
		b = append(b, enc...)
	}
	return b
}

// DecodePropMap is the inverse of EncodePropMap. No bytes decode as an
// empty map.
func DecodePropMap(b []byte) (map[uint16]Value, error) {
	out := map[uint16]Value{}
	if len(b) == 0 {
		return out, nil
	}
	if b[0] != propMapVersion {
		return nil, fmt.Errorf("exec: property map version %d, want %d", b[0], propMapVersion)
	}
	for rest := b[1:]; len(rest) > 0; {
		if len(rest) < 6 {
			return nil, fmt.Errorf("exec: property map truncated (%d bytes left)", len(rest))
		}
		k := binary.BigEndian.Uint16(rest)
		n := int(binary.BigEndian.Uint32(rest[2:]))
		rest = rest[6:]
		if n > len(rest) {
			return nil, fmt.Errorf("exec: property %d is %d bytes, %d left", k, n, len(rest))
		}
		v, err := DecodeValue(rest[:n])
		if err != nil {
			return nil, err
		}
		out[k] = v
		rest = rest[n:]
	}
	return out, nil
}

// EdgePropertySource reads relationship properties. A PropertySource that
// can also answer for edges implements it; one that cannot (the routed
// cluster sources, until they learn edge rows) makes `r.prop` fail by name
// rather than read null.
type EdgePropertySource interface {
	EdgeProp(e EdgeRef, prop uint16) (Value, error)
}

// EdgeProps returns every property of an edge, for returning the edge
// whole. Null-free; empty when the edge has none or no longer exists.
func (p *KVPropertySource) EdgeProps(e EdgeRef) (map[uint16]Value, error) {
	b, err := p.txn.Get(kv.AdjOutKey(p.pid, e.Src, e.EType, e.Dst, e.Seq))
	if errors.Is(err, kv.ErrNotFound) {
		return map[uint16]Value{}, nil
	}
	if err != nil {
		return nil, err
	}
	return DecodePropMap(b)
}

// EdgeProp reads one property of an edge from its forward adjacency row.
func (p *KVPropertySource) EdgeProp(e EdgeRef, prop uint16) (Value, error) {
	m, err := p.EdgeProps(e)
	if err != nil {
		return Null(), err
	}
	return m[prop], nil // absent reads as null
}

// EdgeSource lists the edges at a vertex, one per edge — parallel edges
// included, which is what a cursor (a set of neighbours) cannot say.
type EdgeSource interface {
	// Edges lists vid's edges of the given types (empty: every type), out-
	// or in-bound, each in its stored direction.
	Edges(vid uint64, out bool, types []uint16) ([]EdgeRef, error)
}

// KVEdgeSource reads adjacency rows inside an open transaction.
type KVEdgeSource struct {
	txn *kv.Txn
	pid uint32
}

func NewKVEdgeSource(x *kv.Txn, pid uint32) *KVEdgeSource {
	return &KVEdgeSource{txn: x, pid: pid}
}

func (s *KVEdgeSource) Edges(vid uint64, out bool, types []uint16) ([]EdgeRef, error) {
	var prefixes [][]byte
	switch {
	case len(types) > 0:
		for _, et := range types {
			if out {
				prefixes = append(prefixes, kv.AdjOutPrefix(s.pid, vid, et))
			} else {
				prefixes = append(prefixes, kv.AdjInPrefix(s.pid, vid, et))
			}
		}
	default:
		tag := kv.TagAdjIn
		if out {
			tag = kv.TagAdjOut
		}
		prefixes = [][]byte{binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(s.pid, tag), vid)}
	}
	var refs []EdgeRef
	for _, prefix := range prefixes {
		err := s.txn.ScanPrefix(prefix, func(k, _ []byte) error {
			if len(k) != kv.AdjKeyLen {
				return fmt.Errorf("exec: adjacency key is %d bytes, want %d", len(k), kv.AdjKeyLen)
			}
			// ParseAdjKey returns an in-row's endpoints in edge order too.
			_, _, src, et, dst, seq := kv.ParseAdjKey(k)
			refs = append(refs, EdgeRef{Src: src, Dst: dst, EType: et, Seq: seq})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return refs, nil
}

// ExpandDir is which adjacency an ExpandEdges walks.
type ExpandDir uint8

const (
	ExpandOut ExpandDir = iota
	ExpandIn
	ExpandBoth
)

// ExpandEdges is Expand that also binds the relationship: one output row
// per EDGE, with rel bound to its identity and to bound to the far end.
type ExpandEdges struct {
	child          Operator
	src            EdgeSource
	from, to, rel  string
	types          []uint16
	dir            ExpandDir
	curRow, row    Row
	pending        []EdgeRef
	pendingFarEnds []uint64
	err            error
}

func NewExpandEdges(child Operator, src EdgeSource, from, rel, to string, types []uint16, dir ExpandDir) *ExpandEdges {
	return &ExpandEdges{child: child, src: src, from: from, to: to, rel: rel, types: types, dir: dir}
}

func (e *ExpandEdges) Next() bool {
	if e.err != nil {
		return false
	}
	for len(e.pending) == 0 {
		if !e.child.Next() {
			return false
		}
		e.curRow = e.child.Row()
		vid, ok := e.curRow[e.from].AsVID()
		if !ok {
			e.err = fmt.Errorf("exec: Expand: %q is not a vertex binding (%v)", e.from, e.curRow[e.from])
			return false
		}
		if err := e.load(vid); err != nil {
			e.err = err
			return false
		}
	}
	ref, far := e.pending[0], e.pendingFarEnds[0]
	e.pending, e.pendingFarEnds = e.pending[1:], e.pendingFarEnds[1:]
	e.row = e.curRow.clone()
	e.row[e.rel] = Edge(ref)
	e.row[e.to] = VID(far)
	return true
}

func (e *ExpandEdges) load(vid uint64) error {
	if e.dir != ExpandIn {
		out, err := e.src.Edges(vid, true, e.types)
		if err != nil {
			return err
		}
		for _, r := range out {
			e.pending = append(e.pending, r)
			e.pendingFarEnds = append(e.pendingFarEnds, r.Dst)
		}
	}
	if e.dir != ExpandOut {
		in, err := e.src.Edges(vid, false, e.types)
		if err != nil {
			return err
		}
		for _, r := range in {
			if e.dir == ExpandBoth && r.Src == vid {
				continue // a self-loop, already bound once from the out side
			}
			e.pending = append(e.pending, r)
			e.pendingFarEnds = append(e.pendingFarEnds, r.Src)
		}
	}
	return nil
}

func (e *ExpandEdges) Row() Row { return e.row }
func (e *ExpandEdges) Err() error {
	if e.err != nil {
		return e.err
	}
	return e.child.Err()
}
func (e *ExpandEdges) Close() { e.child.Close() }
