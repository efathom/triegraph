// Package index implements the cursor stack that backs both worst-case
// optimal joins (Leapfrog Triejoin) and neighbor sampling. One structure,
// two engines (spec §4.3, §8.4, §10.2).
package index

import "sort"

// Cursor is the LTJ access contract: forward iteration over sorted keys with
// O(log N) seek. Veldhuizen (ICDT 2014) requires next()/seek() in O(log N).
//
// A fresh cursor is positioned at its FIRST element (if any). After Next or
// Seek, the cursor is positioned at the corresponding element or exhausted.
//
// Keys are STRICTLY INCREASING: a cursor is one level of a trie, i.e. a set.
// This matters because the underlying storage is not a set — an adjacency
// key is src|etype|dst|seq, so parallel edges to the same dst are distinct
// keys with the same Key(). Implementations must collapse those runs; a
// cursor that repeats a key makes Intersect yield the match once per
// repetition, silently inflating the cardinality of every cyclic pattern.
//
// Err reports a failure that stopped the cursor early. An exhausted cursor
// and a failed cursor are indistinguishable from AtEnd alone, so every
// consumer that finishes a cursor MUST check Err — otherwise a storage
// error reads back as "this vertex has no neighbours" and the query returns
// a short result set that looks successful.
//
// Close releases whatever the cursor owns (Badger iterators, read
// transactions, arena pins). It is idempotent and safe to call on an
// exhausted cursor.
type Cursor interface {
	// Next advances to the next distinct key; false when exhausted.
	Next() bool
	// Seek advances to the first key >= target.
	Seek(target uint64)
	// Key returns the current key. Only valid when !AtEnd().
	Key() uint64
	AtEnd() bool
	// Err reports the error that stopped this cursor, or nil.
	Err() error
	// Close releases the cursor's resources. Idempotent.
	Close()
}

// SliceCursor is a Cursor over an in-memory sorted slice (arena-backed in
// production via AdjRun; plain slices in tests). The slice may contain
// repeated keys — the cursor collapses them, per the Cursor contract.
type SliceCursor struct {
	keys []uint64
	pos  int
}

func NewSliceCursor(keys []uint64) *SliceCursor { return &SliceCursor{keys: keys} }

func (c *SliceCursor) AtEnd() bool { return c.pos >= len(c.keys) }
func (c *SliceCursor) Key() uint64 { return c.keys[c.pos] }
func (c *SliceCursor) Err() error  { return nil }
func (c *SliceCursor) Close()      {}

// Next advances past the whole run of the current key.
func (c *SliceCursor) Next() bool {
	if c.AtEnd() {
		return false
	}
	k := c.keys[c.pos]
	for c.pos < len(c.keys) && c.keys[c.pos] == k {
		c.pos++
	}
	return !c.AtEnd()
}

func (c *SliceCursor) Seek(target uint64) {
	i := sort.Search(len(c.keys)-c.pos, func(i int) bool { return c.keys[c.pos+i] >= target })
	c.pos += i
}

// ErrCursor is an empty cursor that carries a failure. A source that cannot
// open a cursor returns one of these instead of nil, so callers do not need
// a second failure path — but the error is only visible through Err, which
// is why every operator folds Err into its own.
type ErrCursor struct{ err error }

// NewErrCursor returns an exhausted cursor reporting err.
func NewErrCursor(err error) *ErrCursor { return &ErrCursor{err: err} }

func (c *ErrCursor) Next() bool  { return false }
func (c *ErrCursor) Seek(uint64) {}
func (c *ErrCursor) Key() uint64 { return 0 }
func (c *ErrCursor) AtEnd() bool { return true }
func (c *ErrCursor) Err() error  { return c.err }
func (c *ErrCursor) Close()      {}

// Merge2 merges two sorted cursors (Tier-0 delta run ∪ Tier-1 snapshot),
// yielding each key once (dedup on equality). Cost contract is preserved:
// Seek is O(log N) in each tier.
type Merge2 struct {
	a, b Cursor
}

func NewMerge2(a, b Cursor) *Merge2 { return &Merge2{a: a, b: b} }

func (m *Merge2) AtEnd() bool { return m.a.AtEnd() && m.b.AtEnd() }

// Err reports the first failing tier, so an error anywhere in a merged
// stack reaches the operator that owns the cursor.
func (m *Merge2) Err() error {
	if err := m.a.Err(); err != nil {
		return err
	}
	return m.b.Err()
}

func (m *Merge2) Key() uint64 {
	switch {
	case m.a.AtEnd():
		return m.b.Key()
	case m.b.AtEnd():
		return m.a.Key()
	case m.a.Key() <= m.b.Key():
		return m.a.Key()
	default:
		return m.b.Key()
	}
}

func (m *Merge2) Next() bool {
	if m.AtEnd() {
		return false
	}
	k := m.Key()
	if !m.a.AtEnd() && m.a.Key() == k {
		m.a.Next()
	}
	if !m.b.AtEnd() && m.b.Key() == k {
		m.b.Next()
	}
	return !m.AtEnd()
}

func (m *Merge2) Seek(target uint64) {
	if !m.a.AtEnd() {
		m.a.Seek(target)
	}
	if !m.b.AtEnd() {
		m.b.Seek(target)
	}
}

// Close releases both tiers.
func (m *Merge2) Close() {
	m.a.Close()
	m.b.Close()
}

// CloseAll closes every non-nil cursor in cs. Operators use it to release a
// cursor set on the error and exhaustion paths alike.
func CloseAll(cs []Cursor) {
	for _, c := range cs {
		if c != nil {
			c.Close()
		}
	}
}

// FirstErr reports the first error carried by any cursor in cs.
func FirstErr(cs []Cursor) error {
	for _, c := range cs {
		if c == nil {
			continue
		}
		if err := c.Err(); err != nil {
			return err
		}
	}
	return nil
}

// MergeN merges k sorted cursors, yielding each key once. It folds Merge2
// pairwise so the O(log N) seek contract of every tier is preserved; k is
// the number of edge types in a pattern, which is small.
func MergeN(cs []Cursor) Cursor {
	switch len(cs) {
	case 0:
		return NewSliceCursor(nil)
	case 1:
		return cs[0]
	}
	acc := cs[0]
	for _, c := range cs[1:] {
		acc = NewMerge2(acc, c)
	}
	return acc
}
