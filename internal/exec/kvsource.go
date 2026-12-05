package exec

import (
	"sync"

	"triegraph/internal/index"
	"triegraph/internal/kv"
)

// KVCursorSource is the production CursorSource: one Badger-backed cursor
// per (partition, vid, etype), merged across edge types.
//
// The M1 shape is single-partition. M2-7 replaces this with a routed
// source that consults the replica directory and fans out ExpandRemote.
type KVCursorSource struct {
	store *kv.Store
	// txn, when set, is where cursors come from instead of a fresh read
	// transaction each: a write transaction's snapshot and overlay.
	txn    *kv.Txn
	ts     uint64
	pid    uint32
	etypes []uint16

	mu     sync.Mutex
	serial uint64
	// open holds only cursors that are still live. A cursor deregisters
	// itself on Close, so this tracks concurrent depth (one or two for a
	// tuple-at-a-time pipeline) rather than growing with every vertex the
	// query expands.
	open map[uint64]index.Cursor
}

// NewKVCursorSource opens cursors at snapshot ts (0 = latest). etypes
// selects which edge types participate; empty means "the planner did not
// constrain the type", which M1 rejects rather than scanning every type.
func NewKVCursorSource(s *kv.Store, ts uint64, pid uint32, etypes []uint16) *KVCursorSource {
	return &KVCursorSource{store: s, ts: ts, pid: pid, etypes: etypes,
		open: map[uint64]index.Cursor{}}
}

// NewKVTxnCursorSource opens every cursor on x — its snapshot and, when x
// carries one, its overlay — so a write transaction's expansions see its
// own writes. x must outlive the source.
func NewKVTxnCursorSource(x *kv.Txn, pid uint32, etypes []uint16) *KVCursorSource {
	return &KVCursorSource{txn: x, pid: pid, etypes: etypes, open: map[uint64]index.Cursor{}}
}

var _ TypedCursorSource = (*KVCursorSource)(nil)

func (s *KVCursorSource) Out(vid uint64) index.Cursor { return s.cursor(vid, true, s.etypes) }
func (s *KVCursorSource) In(vid uint64) index.Cursor  { return s.cursor(vid, false, s.etypes) }

// OutTyped restricts the out-adjacency to types. Empty types means every
// type the source carries — the same cursor Out returns.
func (s *KVCursorSource) OutTyped(vid uint64, types []uint16) index.Cursor {
	if len(types) == 0 {
		types = s.etypes
	}
	return s.cursor(vid, true, types)
}

// InTyped restricts the in-adjacency to types. Empty types means every
// type the source carries — the same cursor In returns.
func (s *KVCursorSource) InTyped(vid uint64, types []uint16) index.Cursor {
	if len(types) == 0 {
		types = s.etypes
	}
	return s.cursor(vid, false, types)
}

func (s *KVCursorSource) cursor(vid uint64, out bool, etypes []uint16) index.Cursor {
	cs := make([]index.Cursor, 0, len(etypes))
	for _, et := range etypes {
		var (
			c   index.Cursor
			err error
		)
		switch {
		case s.txn != nil:
			c = s.txn.AdjCursor(s.pid, vid, et, !out)
		case out:
			c, err = s.store.NewAdjCursor(s.ts, s.pid, vid, et)
		default:
			c, err = s.store.NewAdjInCursor(s.ts, s.pid, vid, et)
		}
		if err != nil {
			index.CloseAll(cs)
			// An ErrCursor is exhausted AND carries the failure, so the
			// operator sees no neighbours and a non-nil Err rather than a
			// silently short result set.
			return index.NewErrCursor(err)
		}
		cs = append(cs, c)
	}
	return s.track(index.MergeN(cs))
}

// track registers a live cursor so Close can release one the caller
// abandoned, and returns a wrapper that deregisters on Close.
func (s *KVCursorSource) track(c index.Cursor) index.Cursor {
	s.mu.Lock()
	s.serial++
	id := s.serial
	s.open[id] = c
	s.mu.Unlock()
	return &trackedCursor{Cursor: c, src: s, id: id}
}

// trackedCursor is a Cursor that removes itself from its source's live set
// when closed. Everything except Close is the underlying cursor's.
type trackedCursor struct {
	index.Cursor
	src  *KVCursorSource
	id   uint64
	done bool
}

func (c *trackedCursor) Close() {
	if c.done {
		return
	}
	c.done = true
	c.src.mu.Lock()
	delete(c.src.open, c.id)
	c.src.mu.Unlock()
	c.Cursor.Close()
}

// Close releases any cursor the caller failed to close. Operators own the
// cursors they take, so this is a backstop for the error paths.
func (s *KVCursorSource) Close() {
	s.mu.Lock()
	live := make([]index.Cursor, 0, len(s.open))
	for _, c := range s.open {
		live = append(live, c)
	}
	s.open = map[uint64]index.Cursor{}
	s.mu.Unlock()
	index.CloseAll(live)
}
