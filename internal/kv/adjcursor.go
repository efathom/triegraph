package kv

import (
	badger "github.com/dgraph-io/badger/v4"

	"triegraph/internal/index"
)

// AdjCursor adapts a Badger iterator to an index.Cursor over the dst values
// of one (pid, src, etype) adjacency run. Badger's Seek lands on the first
// key >= target inside the LSM in O(log N), satisfying the LTJ contract
// (spec §4.3 Tier 2).
//
// One adjacency key exists per EDGE (src|etype|dst|seq), so parallel edges
// repeat a dst. A Cursor is one trie level and must be a set, so the cursor
// collapses each run of equal dst — see the index.Cursor contract.
//
// The cursor owns its read transaction; Close releases it and is
// idempotent.
type AdjCursor struct {
	txn     *badger.Txn
	it      *badger.Iterator
	prefix  []byte
	pid     uint32
	src     uint64
	etype   uint16
	reverse bool
	closed  bool
}

// NewAdjCursor opens a cursor over out-adjacency at snapshot ts (0 =
// latest). A specific ts requires a managed store; asking an unmanaged one
// returns ErrUnmanaged rather than panicking inside Badger.
func (s *Store) NewAdjCursor(ts uint64, pid uint32, src uint64, etype uint16) (*AdjCursor, error) {
	return s.newAdjCursor(ts, pid, src, etype, false)
}

// NewAdjInCursor opens a cursor over in-adjacency (reverse) at snapshot ts.
// Key() yields the edge's source.
func (s *Store) NewAdjInCursor(ts uint64, pid uint32, dst uint64, etype uint16) (*AdjCursor, error) {
	return s.newAdjCursor(ts, pid, dst, etype, true)
}

func (s *Store) newAdjCursor(ts uint64, pid uint32, vid uint64, etype uint16, reverse bool) (*AdjCursor, error) {
	var txn *badger.Txn
	switch {
	case ts == 0:
		txn = s.db.NewTransaction(false)
	case !s.managed:
		return nil, ErrUnmanaged
	default:
		txn = s.db.NewTransactionAt(ts, false)
	}
	var prefix []byte
	if reverse {
		prefix = AdjInPrefix(pid, vid, etype)
	} else {
		prefix = AdjOutPrefix(pid, vid, etype)
	}
	io := badger.DefaultIteratorOptions
	io.Prefix = prefix
	// Adjacency rows carry no value — the neighbour is in the key — so
	// prefetching values is pure overhead on the hottest loop in the engine.
	io.PrefetchValues = false
	it := txn.NewIterator(io)
	c := &AdjCursor{
		txn:     txn,
		it:      it,
		prefix:  io.Prefix,
		pid:     pid,
		src:     vid,
		etype:   etype,
		reverse: reverse,
	}
	it.Rewind()
	return c, nil
}

func (c *AdjCursor) AtEnd() bool { return !c.it.ValidForPrefix(c.prefix) }

// Err reports the failure that stopped this cursor. Badger surfaces read
// errors when the iterator is created rather than during iteration, so an
// AdjCursor that exists has already succeeded; the method is part of the
// index.Cursor contract so a merged stack can report a failing tier.
func (c *AdjCursor) Err() error { return nil }

func (c *AdjCursor) Key() uint64 {
	_, _, src, _, dst, _ := ParseAdjKey(c.it.Item().Key())
	if c.reverse {
		return src
	}
	return dst
}

// Next advances past every remaining edge to the current dst, so the cursor
// yields each neighbour exactly once.
func (c *AdjCursor) Next() bool {
	if c.AtEnd() {
		return false
	}
	cur := c.Key()
	for {
		c.it.Next()
		if c.AtEnd() || c.Key() != cur {
			return !c.AtEnd()
		}
	}
}

// Seek positions at the first edge whose neighbour is >= target. seq=0 is
// the lowest key in a neighbour's run, so the landing point is that run's
// first edge.
func (c *AdjCursor) Seek(target uint64) {
	if c.reverse {
		c.it.Seek(AdjInKey(c.pid, c.src, c.etype, target, 0))
		return
	}
	c.it.Seek(AdjOutSeekKey(c.pid, c.src, c.etype, target))
}

// Close releases the iterator and the read transaction. Idempotent.
func (c *AdjCursor) Close() {
	if c.closed {
		return
	}
	c.closed = true
	c.it.Close()
	c.txn.Discard()
}

// Compile-time assertion: AdjCursor satisfies the LTJ cursor contract.
var _ index.Cursor = (*AdjCursor)(nil)
