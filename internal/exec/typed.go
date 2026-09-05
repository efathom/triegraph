package exec

import (
	"fmt"

	"triegraph/internal/index"
)

// TypedCursorSource is a CursorSource that can restrict adjacency to a set
// of edge types per call.
//
// The query-wide CursorSource a plan compiles against is built over the
// UNION of every edge type the plan touches, so opening an untyped cursor
// for a leg that names [:A] silently scans [:B] too whenever the same plan
// touches it. Legs must therefore open per-leg cursors through this
// interface. Sources that predate it keep working: openTyped falls back to
// the untyped cursor when the leg is untyped (Types empty = any type), and
// reports a loud error when a typed leg meets an untyped source — a missing
// filter must never read back as a result set.
type TypedCursorSource interface {
	CursorSource
	// OutTyped returns a cursor over sorted out-neighbors of vid restricted
	// to types. An empty types means every type the source carries.
	OutTyped(vid uint64, types []uint16) index.Cursor
	// InTyped returns a cursor over sorted in-neighbors of vid restricted
	// to types. An empty types means every type the source carries.
	InTyped(vid uint64, types []uint16) index.Cursor
}

// openOut opens the out-adjacency of vid restricted to types.
func openOut(src CursorSource, vid uint64, types []uint16) (index.Cursor, error) {
	if len(types) == 0 {
		return src.Out(vid), nil
	}
	ts, ok := src.(TypedCursorSource)
	if !ok {
		return nil, fmt.Errorf(
			"exec: edge-type filter %v needs a typed cursor source, got %T", types, src)
	}
	return ts.OutTyped(vid, types), nil
}

// openIn opens the in-adjacency of vid restricted to types.
func openIn(src CursorSource, vid uint64, types []uint16) (index.Cursor, error) {
	if len(types) == 0 {
		return src.In(vid), nil
	}
	ts, ok := src.(TypedCursorSource)
	if !ok {
		return nil, fmt.Errorf(
			"exec: edge-type filter %v needs a typed cursor source, got %T", types, src)
	}
	return ts.InTyped(vid, types), nil
}

// openBoth opens the union of both adjacencies of vid restricted to types,
// deduplicated — an undirected relationship binds each neighbour once.
func openBoth(src CursorSource, vid uint64, types []uint16) (index.Cursor, error) {
	out, err := openOut(src, vid, types)
	if err != nil {
		return nil, err
	}
	in, err := openIn(src, vid, types)
	if err != nil {
		out.Close()
		return nil, err
	}
	return index.NewMerge2(out, in), nil
}
