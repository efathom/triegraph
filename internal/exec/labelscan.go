package exec

import (
	"triegraph/internal/index"
)

// LabelScan binds one variable to each vertex a label cursor yields.
//
// It is VertexScan's streaming twin. VertexScan takes a []uint64 that
// somebody already materialised; this holds a cursor and pulls one vid at a
// time, so an anchor scan on a large label costs a row rather than the whole
// label set.
//
// It OWNS the cursor and closes it in Close. The cursor in turn reads the
// query's transaction, which outlives the operator — see Node.open, where
// the read transaction lives as long as the Result.
type LabelScan struct {
	bind string
	cur  index.Cursor
	// primed is false until the first Next: a fresh cursor is already
	// positioned at its first element (the index.Cursor contract), so
	// advancing before reading would skip it. This is the "read Key, then
	// Next" discipline internal/index spells out, and getting it backwards
	// silently drops the first vertex of every scan.
	primed bool
	row    Row
	closed bool
}

var _ Operator = (*LabelScan)(nil)

func NewLabelScan(bind string, cur index.Cursor) *LabelScan {
	return &LabelScan{bind: bind, cur: cur}
}

func (s *LabelScan) Next() bool {
	if s.cur == nil || s.closed {
		return false
	}
	if s.primed {
		s.cur.Next()
	}
	s.primed = true
	if s.cur.AtEnd() {
		return false
	}
	s.row = Row{s.bind: VID(s.cur.Key())}
	return true
}

func (s *LabelScan) Row() Row { return s.row }

// Err reports the cursor's failure. Checking it is mandatory, not optional:
// an exhausted and a failed cursor are indistinguishable from AtEnd alone,
// so without this a storage error reads back as "this label has no
// vertices" and the query returns a smaller answer with no error anywhere.
func (s *LabelScan) Err() error {
	if s.cur == nil {
		return nil
	}
	return s.cur.Err()
}

func (s *LabelScan) Close() {
	if s.closed {
		return
	}
	s.closed = true
	if s.cur != nil {
		s.cur.Close()
	}
}
