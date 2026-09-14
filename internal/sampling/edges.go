// Package sampling serves neighbour samples, feature references and deltas
// to trainers. See the design note dated 2026-09-12.
package sampling

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// Edge is one sampled edge: which seed it was drawn for, at which hop.
type Edge struct {
	Seed, Src, Dst uint64
	EType          uint16
	Hop            uint8
	Weight         float32
}

const (
	edgeMagic     = "TGEB"
	edgeVersion   = 1
	edgeHeaderLen = 32
	flagWeights   = 1
)

// edgeBytes is the per-edge payload without the optional weight column.
const edgeBytes = 8 + 8 + 8 + 2 + 1

// EncodeEdges packs edges as little-endian columns behind a 32-byte header:
//
//	[magic 4][version u32][n u32][reserved u32][flags u64][pad 8]
//	seed fixed64[n] | src fixed64[n] | dst fixed64[n] | etype u16[n] | hop u8[n] | weight f32[n] iff flags&1
//
// Columns, so a reader maps each with one numpy.frombuffer and no parse.
func EncodeEdges(edges []Edge, withWeights bool) []byte {
	n := len(edges)
	size := edgeHeaderLen + n*edgeBytes
	if withWeights {
		size += n * 4
	}
	b := make([]byte, size)
	copy(b[0:4], edgeMagic)
	binary.LittleEndian.PutUint32(b[4:8], edgeVersion)
	binary.LittleEndian.PutUint32(b[8:12], uint32(n))
	var flags uint64
	if withWeights {
		flags |= flagWeights
	}
	binary.LittleEndian.PutUint64(b[16:24], flags)
	off := edgeHeaderLen
	for _, e := range edges {
		binary.LittleEndian.PutUint64(b[off:], e.Seed)
		off += 8
	}
	for _, e := range edges {
		binary.LittleEndian.PutUint64(b[off:], e.Src)
		off += 8
	}
	for _, e := range edges {
		binary.LittleEndian.PutUint64(b[off:], e.Dst)
		off += 8
	}
	for _, e := range edges {
		binary.LittleEndian.PutUint16(b[off:], e.EType)
		off += 2
	}
	for _, e := range edges {
		b[off] = e.Hop
		off++
	}
	if withWeights {
		for _, e := range edges {
			binary.LittleEndian.PutUint32(b[off:], math.Float32bits(e.Weight))
			off += 4
		}
	}
	return b
}

// DecodeEdges is EncodeEdges backwards. A buffer that is not exactly the
// size its header implies is an error, not a shorter result.
func DecodeEdges(b []byte) ([]Edge, error) {
	if len(b) < edgeHeaderLen || string(b[0:4]) != edgeMagic {
		return nil, errors.New("sampling: not an edge block")
	}
	if v := binary.LittleEndian.Uint32(b[4:8]); v != edgeVersion {
		return nil, fmt.Errorf("sampling: edge block version %d, want %d", v, edgeVersion)
	}
	n := int(binary.LittleEndian.Uint32(b[8:12]))
	flags := binary.LittleEndian.Uint64(b[16:24])
	withWeights := flags&flagWeights != 0
	size := edgeHeaderLen + n*edgeBytes
	if withWeights {
		size += n * 4
	}
	if len(b) != size {
		return nil, fmt.Errorf("sampling: edge block is %d bytes, header implies %d", len(b), size)
	}
	out := make([]Edge, n)
	off := edgeHeaderLen
	for i := range out {
		out[i].Seed = binary.LittleEndian.Uint64(b[off:])
		off += 8
	}
	for i := range out {
		out[i].Src = binary.LittleEndian.Uint64(b[off:])
		off += 8
	}
	for i := range out {
		out[i].Dst = binary.LittleEndian.Uint64(b[off:])
		off += 8
	}
	for i := range out {
		out[i].EType = binary.LittleEndian.Uint16(b[off:])
		off += 2
	}
	for i := range out {
		out[i].Hop = b[off]
		off++
	}
	if withWeights {
		for i := range out {
			out[i].Weight = math.Float32frombits(binary.LittleEndian.Uint32(b[off:]))
			off += 4
		}
	}
	return out, nil
}

// EncodeVIDs packs vertex ids as a bare fixed64[] column.
func EncodeVIDs(vids []uint64) []byte {
	b := make([]byte, 8*len(vids))
	for i, v := range vids {
		binary.LittleEndian.PutUint64(b[8*i:], v)
	}
	return b
}

// DecodeVIDs is EncodeVIDs backwards.
func DecodeVIDs(b []byte) ([]uint64, error) {
	if len(b)%8 != 0 {
		return nil, fmt.Errorf("sampling: vid column is %d bytes, not a multiple of 8", len(b))
	}
	out := make([]uint64, len(b)/8)
	for i := range out {
		out[i] = binary.LittleEndian.Uint64(b[8*i:])
	}
	return out, nil
}
