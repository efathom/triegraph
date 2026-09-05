package kv

import (
	"errors"
	"fmt"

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
	// err is the sticky scan failure reported by Err. Badger reports read
	// errors at iterator creation (which newAdjCursor already returns), so
	// what remains observable mid-scan is misuse the contract forbids —
	// reading past the end or from a corrupt key — and that must surface
	// through Err rather than panic inside Badger or ParseAdjKey, or the
	// LTJ layer reads it as "no neighbours".
	err error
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

func (c *AdjCursor) AtEnd() bool {
	if c.closed {
		return true
	}
	return !c.it.ValidForPrefix(c.prefix)
}

// Err reports the failure that stopped this cursor. The first failure
// sticks: later Next/Seek calls are no-ops once the scan has failed, so the
// error the operator sees is the one that stopped the scan, not whatever a
// retry happened to hit.
func (c *AdjCursor) Err() error { return c.err }

// fail records the scan's first failure. Later failures are dropped — the
// cursor is already stopped, and the original error is the actionable one.
func (c *AdjCursor) fail(err error) {
	if c.err == nil {
		c.err = err
	}
}

var errCursorExhausted = errors.New("kv: adjacency cursor read past the end")

func (c *AdjCursor) Key() uint64 {
	if c.AtEnd() {
		c.fail(errCursorExhausted)
		return 0
	}
	kb := c.it.Item().Key()
	if len(kb) < AdjKeyLen {
		// A short key under an adjacency prefix is corruption, not a short
		// row: ParseAdjKey would slice past it and panic with no key bytes.
		c.fail(fmt.Errorf("kv: adjacency key is %d bytes, want %d", len(kb), AdjKeyLen))
		return 0
	}
	_, _, src, _, dst, _ := ParseAdjKey(kb)
	if c.reverse {
		return src
	}
	return dst
}

// Next advances past every remaining edge to the current dst, so the cursor
// yields each neighbour exactly once. Once failed the cursor stays stopped:
// advancing past corruption would yield keys the scan never validated.
func (c *AdjCursor) Next() bool {
	if c.err != nil {
		return false
	}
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
// first edge. Seeking a failed or closed cursor is a no-op: the sticky error
// already says why the scan stopped.
func (c *AdjCursor) Seek(target uint64) {
	if c.closed || c.err != nil {
		return
	}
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
