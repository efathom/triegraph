package exec

import (
	"triegraph/internal/index"
)

// TieredCursorSource assembles the index stack of spec §4.3:
//
//	Tier 0  delta run  — edges since the last snapshot rebuild
//	Tier 1  Ring       — the immutable compact snapshot
//	Tier 2  Badger     — durable ground truth
//
// Correctness rests on one invariant: a Tier-1 snapshot is complete only
// for vertices nobody has written since it was built. `Dirty` names the
// rest, and those go straight to Badger, which is always complete.
//
// Deciding by "every tier came back empty" instead — the obvious shortcut —
// is wrong in exactly the case that matters: a vertex that already had
// edges when the snapshot was taken never looks empty, so an edge added to
// it afterwards would never be seen again.
//
// Merge2 preserves each tier's O(log N) seek, so the merged cursor still
// satisfies the LTJ cost contract, and it dedupes on equality so an edge
// present in both the delta and the snapshot is yielded once.
type TieredCursorSource struct {
	snapshot *index.Ring
	delta    *index.Ring
	fallback CursorSource
	etypes   []uint16
	dirty    func(vid uint64) bool
}

// NewTieredCursorSource builds the stack. dirty reports whether a vertex has
// been written since the snapshot was built; a nil dirty means "assume
// everything is dirty", which degrades to reading Badger directly rather
// than to returning stale rows.
func NewTieredCursorSource(snapshot, delta *index.Ring, fallback CursorSource,
	etypes []uint16, dirty func(vid uint64) bool) *TieredCursorSource {
	return &TieredCursorSource{
		snapshot: snapshot, delta: delta, fallback: fallback,
		etypes: etypes, dirty: dirty,
	}
}

var _ TypedCursorSource = (*TieredCursorSource)(nil)

func (s *TieredCursorSource) Out(vid uint64) index.Cursor { return s.cursor(vid, true, s.etypes) }
func (s *TieredCursorSource) In(vid uint64) index.Cursor  { return s.cursor(vid, false, s.etypes) }

// OutTyped restricts the out-adjacency to types. Empty types means every
// type the source carries — the same cursor Out returns.
func (s *TieredCursorSource) OutTyped(vid uint64, types []uint16) index.Cursor {
	if len(types) == 0 {
		types = s.etypes
	}
	return s.cursor(vid, true, types)
}

// InTyped restricts the in-adjacency to types. Empty types means every
// type the source carries — the same cursor In returns.
func (s *TieredCursorSource) InTyped(vid uint64, types []uint16) index.Cursor {
	if len(types) == 0 {
		types = s.etypes
	}
	return s.cursor(vid, false, types)
}

func (s *TieredCursorSource) cursor(vid uint64, out bool, etypes []uint16) index.Cursor {
	if s.snapshot == nil || s.dirty == nil || s.dirty(vid) {
		return s.fallbackCursorTyped(vid, out, etypes)
	}
	cs := make([]index.Cursor, 0, 2*len(etypes))
	for _, et := range etypes {
		cs = appendTier(cs, s.snapshot, vid, et, out)
		cs = appendTier(cs, s.delta, vid, et, out)
	}
	// A clean vertex with nothing in the snapshot genuinely has no edges of
	// these types — the snapshot was built from the whole partition. Falling
	// through anyway costs one Badger seek and makes the source correct even
	// against a snapshot built from a partial scan.
	if allEmpty(cs) {
		index.CloseAll(cs)
		return s.fallbackCursorTyped(vid, out, etypes)
	}
	return index.MergeN(cs)
}

func (s *TieredCursorSource) fallbackCursor(vid uint64, out bool) index.Cursor {
	return s.fallbackCursorTyped(vid, out, s.etypes)
}

func (s *TieredCursorSource) fallbackCursorTyped(vid uint64, out bool, etypes []uint16) index.Cursor {
	if s.fallback == nil {
		return index.NewSliceCursor(nil)
	}
	// The fallback may itself be type-aware (a KVCursorSource built over the
	// same union): prefer a restricted cursor so a typed leg does not widen
	// back to the union on the tier that missed.
	if len(etypes) > 0 {
		if ts, ok := s.fallback.(TypedCursorSource); ok {
			if out {
				return ts.OutTyped(vid, etypes)
			}
			return ts.InTyped(vid, etypes)
		}
	}
	if out {
		return s.fallback.Out(vid)
	}
	return s.fallback.In(vid)
}

func appendTier(cs []index.Cursor, r *index.Ring, vid uint64, et uint16, out bool) []index.Cursor {
	if r == nil {
		return cs
	}
	if out {
		return append(cs, r.Out(vid, et))
	}
	return append(cs, r.In(vid, et))
}

func allEmpty(cs []index.Cursor) bool {
	for _, c := range cs {
		if !c.AtEnd() {
			return false
		}
	}
	return true
}
