package server

// vidSet is an exact set of vertex ids, stored as a chunked bitmap.
//
// It exists because the snapshot rebuild counts distinct sources and
// distinct destinations per edge type, and a map[uint64]struct{} costs
// roughly fifty bytes per member. At 31M vertices across a handful of
// edge types that is several gigabytes held for the length of the scan,
// which is what killed a scale-10 load: the rebuild ran the machine out
// of memory after the load itself had finished.
//
// Chunked rather than one flat bitmap because vertex ids are dense
// *within* a partition's range but the range itself can start anywhere.
// A flat bitmap indexed by raw vid would size itself to the largest id;
// a chunk map pays only for the blocks that are actually occupied. Dense
// ids cost one bit each, sparse ids one chunk each, and neither case
// degenerates.
type vidSet struct {
	chunks map[uint64]*[chunkWords]uint64
	n      int
}

const (
	// chunkBits is how many ids one chunk covers, and chunkWords the
	// uint64s that takes. 65536 ids per 8 KiB chunk keeps a dense
	// partition at one bit per vertex without making a sparse one pay
	// for a megabyte per stray id.
	chunkBits  = 1 << 16
	chunkWords = chunkBits / 64
)

func newVIDSet() *vidSet {
	return &vidSet{chunks: map[uint64]*[chunkWords]uint64{}}
}

// add records vid and reports whether it was newly added.
func (s *vidSet) add(vid uint64) bool {
	key, word, bit := vid/chunkBits, (vid%chunkBits)/64, vid%64
	c := s.chunks[key]
	if c == nil {
		c = new([chunkWords]uint64)
		s.chunks[key] = c
	}
	mask := uint64(1) << bit
	if c[word]&mask != 0 {
		return false
	}
	c[word] |= mask
	s.n++
	return true
}

// len is how many distinct ids have been added.
func (s *vidSet) len() int { return s.n }
