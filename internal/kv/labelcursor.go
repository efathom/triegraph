package kv

import (
	"encoding/binary"
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// errShortLabelKey is a label-index row too short to hold a vid.
var errShortLabelKey = errors.New("kv: label index key is too short to carry a vertex id")

// LabelCursor is an index.Cursor over the label index (tag 0x05): the
// streaming form of the ScanAll{ByLabel} primitive (spec §8.5).
//
// It exists because LabelVertices materialises the whole label set into one
// slice. At LDBC SF10 that is tens of millions of ids for :Comment, so an
// anchor scan on a large label allocated hundreds of megabytes before the
// query returned its first row — which is not a slow query, it is a query
// that measures allocation.
//
// Unlike AdjCursor, this does NOT own a transaction. It is opened on the
// caller's *Txn and reads that transaction's snapshot, which is the point: a
// scan must see the same graph as the expansions above it, and a
// self-opened transaction would read a snapshot taken at a different moment.
// The caller closes the cursor before the transaction it came from.
type LabelCursor struct {
	it     *badger.Iterator
	prefix []byte
	// vidAt is where the vid sits in a row's key: after the label for the
	// label index, straight after the header for the vertex stubs.
	vidAt  int
	closed bool
	// err is the sticky failure reported by Err. Badger surfaces read
	// errors at iterator creation rather than mid-scan, so what remains
	// observable here is a key too short to carry a vid — corruption, which
	// must surface through Err rather than be read as "this label has no
	// more vertices".
	err error
}

// LabelCursor opens a cursor over every vid holding label, ascending.
//
// Keys in the label index are (label, vid) big-endian, so Badger's own key
// order IS vid order within one label — no sort, and Seek is a real seek.
func (x *Txn) LabelCursor(pid uint32, label uint16) *LabelCursor {
	prefix := LabelIndexPrefix(pid, label)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false // label-index rows carry no value
	c := &LabelCursor{it: x.t.NewIterator(opts), prefix: prefix, vidAt: HdrLen + 2}
	c.it.Rewind()
	return c
}

// VertexCursor opens a cursor over every vertex of the partition,
// ascending: the vertex stubs (tag 0x04). It is the scan behind an anchor
// with no label, and the same cursor type as a label scan, so everything
// that streams a label streams this.
func (x *Txn) VertexCursor(pid uint32) *LabelCursor {
	prefix := PartitionTagPrefix(pid, TagVertexStub)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false // stubs carry no value
	c := &LabelCursor{it: x.t.NewIterator(opts), prefix: prefix, vidAt: HdrLen}
	c.it.Rewind()
	return c
}

func (c *LabelCursor) AtEnd() bool {
	if c.closed || c.err != nil {
		return true
	}
	return !c.it.ValidForPrefix(c.prefix)
}

// Key returns the current vid. Valid only when !AtEnd().
func (c *LabelCursor) Key() uint64 {
	if c.AtEnd() {
		return 0
	}
	k := c.it.Item().Key()
	if len(k) < c.vidAt+8 {
		// A key too short to carry a vid is corruption. Recording it rather
		// than slicing past the end is what keeps a damaged index from
		// reading back as an empty label.
		c.err = errShortLabelKey
		return 0
	}
	return binary.BigEndian.Uint64(k[c.vidAt:])
}

func (c *LabelCursor) Next() bool {
	if c.AtEnd() {
		return false
	}
	c.it.Next()
	return !c.AtEnd()
}

// Seek advances to the first vid >= target.
func (c *LabelCursor) Seek(target uint64) {
	if c.closed || c.err != nil {
		return
	}
	// The seek key is the full (pid, label, vid) tuple, not a bare vid:
	// prefix and target share one key space, and seeking a bare vid would
	// land in another partition's or another label's range.
	seek := make([]byte, c.vidAt+8)
	copy(seek, c.prefix)
	binary.BigEndian.PutUint64(seek[c.vidAt:], target)
	c.it.Seek(seek)
}

func (c *LabelCursor) Err() error { return c.err }

// Close releases the iterator. Idempotent, matching AdjCursor: a caller that
// defers a close and also closes on an early return must not have to track
// which happened.
func (c *LabelCursor) Close() {
	if c.closed {
		return
	}
	c.closed = true
	c.it.Close()
}
