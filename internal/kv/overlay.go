package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/ristretto/v2/z"

	"triegraph/internal/index"
)

// Overlay is a write transaction's own buffer, read through a snapshot of
// the store: a key the buffer holds answers from the buffer (a value, or
// deleted), and every other key from the snapshot. Keys are full keys,
// partition prefix included.
type Overlay interface {
	// Get reports the buffered write of key: ok is false when the buffer
	// does not hold it.
	Get(key []byte) (val []byte, deleted, ok bool)
	// Range lists the buffered writes under prefix, sorted by key; a
	// delete is an Op with Delete set.
	Range(prefix []byte) []Op
}

// SetOverlay makes every read of this transaction -- Get, ScanPrefix,
// ScanFrom, LabelCursor, VertexCursor and AdjCursor -- see o merged over
// the snapshot. A cursor takes the buffer's contents when it is opened.
func (x *Txn) SetOverlay(o Overlay) { x.overlay = o }

// mergeIter walks a Badger iterator under prefix merged with an overlay's
// buffered writes: a buffered key replaces the stored one, a buffered
// delete hides it. With no overlay it is the plain iterator.
type mergeIter struct {
	it     *badger.Iterator
	prefix []byte
	ov     []Op
	oi     int
	fromOv bool
	valid  bool
}

func newMergeIter(t *badger.Txn, prefix []byte, prefetch bool, o Overlay) *mergeIter {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = prefetch
	m := &mergeIter{it: t.NewIterator(opts), prefix: prefix}
	if o != nil {
		m.ov = o.Range(prefix)
	}
	return m
}

// seek positions at the first entry >= k; nil k is the prefix's start.
func (m *mergeIter) seek(k []byte) {
	if k == nil {
		m.it.Rewind()
		m.oi = 0
	} else {
		m.it.Seek(k)
		m.oi = sort.Search(len(m.ov), func(i int) bool { return bytes.Compare(m.ov[i].Key, k) >= 0 })
	}
	m.settle()
}

// settle picks the smaller of the two heads, skipping buffered deletes and
// the stored rows they hide.
func (m *mergeIter) settle() {
	for {
		sv := m.it.ValidForPrefix(m.prefix)
		ovv := m.oi < len(m.ov)
		if !sv && !ovv {
			m.valid = false
			return
		}
		if ovv {
			c := -1 // no stored row left: the buffered one is next
			if sv {
				c = bytes.Compare(m.ov[m.oi].Key, m.it.Item().Key())
			}
			if c <= 0 {
				if m.ov[m.oi].Delete {
					if c == 0 {
						m.it.Next()
					}
					m.oi++
					continue
				}
				m.fromOv, m.valid = true, true
				return
			}
		}
		m.fromOv, m.valid = false, true
		return
	}
}

func (m *mergeIter) next() {
	if !m.valid {
		return
	}
	if m.fromOv {
		if m.it.ValidForPrefix(m.prefix) && bytes.Equal(m.it.Item().Key(), m.ov[m.oi].Key) {
			m.it.Next() // the stored row the buffered one replaced
		}
		m.oi++
	} else {
		m.it.Next()
	}
	m.settle()
}

// key is the current key. It aliases iterator memory: copy to keep it.
func (m *mergeIter) key() []byte {
	if m.fromOv {
		return m.ov[m.oi].Key
	}
	return m.it.Item().Key()
}

// value is a copy of the current value.
func (m *mergeIter) value() ([]byte, error) {
	if m.fromOv {
		return append([]byte(nil), m.ov[m.oi].Val...), nil
	}
	return m.it.Item().ValueCopy(nil)
}

func (m *mergeIter) close() { m.it.Close() }

// AdjCursor opens an adjacency cursor on this transaction's snapshot and
// overlay: the out-neighbours of vid over etype, or with reverse its
// in-neighbours. Unlike Store.NewAdjCursor it does not own a transaction;
// the caller closes the cursor before the transaction.
func (x *Txn) AdjCursor(pid uint32, vid uint64, etype uint16, reverse bool) index.Cursor {
	prefix := AdjOutPrefix(pid, vid, etype)
	if reverse {
		prefix = AdjInPrefix(pid, vid, etype)
	}
	c := &txnAdjCursor{m: newMergeIter(x.t, prefix, false, x.overlay),
		pid: pid, vid: vid, etype: etype, reverse: reverse}
	c.m.seek(nil)
	return c
}

// txnAdjCursor is AdjCursor's merged twin; see AdjCursor for the
// contract (one key per neighbour, parallel edges collapsed).
type txnAdjCursor struct {
	m       *mergeIter
	pid     uint32
	vid     uint64
	etype   uint16
	reverse bool
	closed  bool
	err     error
}

func (c *txnAdjCursor) AtEnd() bool { return c.closed || c.err != nil || !c.m.valid }

func (c *txnAdjCursor) Key() uint64 {
	if c.AtEnd() {
		if c.err == nil {
			c.err = errCursorExhausted
		}
		return 0
	}
	k := c.m.key()
	if len(k) < AdjKeyLen {
		c.err = fmt.Errorf("kv: adjacency key is %d bytes, want %d", len(k), AdjKeyLen)
		return 0
	}
	_, _, src, _, dst, _ := ParseAdjKey(k)
	if c.reverse {
		return src
	}
	return dst
}

func (c *txnAdjCursor) Next() bool {
	if c.AtEnd() {
		return false
	}
	cur := c.Key()
	for {
		c.m.next()
		if c.AtEnd() || c.Key() != cur {
			return !c.AtEnd()
		}
	}
}

func (c *txnAdjCursor) Seek(target uint64) {
	if c.closed || c.err != nil {
		return
	}
	if c.reverse {
		c.m.seek(AdjInKey(c.pid, c.vid, c.etype, target, 0))
		return
	}
	c.m.seek(AdjOutSeekKey(c.pid, c.vid, c.etype, target))
}

func (c *txnAdjCursor) Err() error { return c.err }

func (c *txnAdjCursor) Close() {
	if c.closed {
		return
	}
	c.closed = true
	c.m.close()
}

// BeginTxn opens the read snapshot of a write transaction and returns its
// start timestamp: every commit at or below it is visible to the
// snapshot, and none above.
//
// Managed, the start timestamp is the auto counter read under autoMu, the
// lock every auto-timestamped commit (UpdateAuto, CommitTxn) holds from
// taking its timestamp until it has landed -- so nothing at or below it
// is still in flight. Unmanaged, it is the Badger read timestamp, which
// Badger only hands out once every commit below it is done.
//
// The caller Discards the transaction.
func (s *Store) BeginTxn() (*Txn, uint64, error) {
	if !s.managed {
		t := s.db.NewTransaction(false)
		return &Txn{t: t, managed: false}, t.ReadTs(), nil
	}
	s.autoMu.Lock()
	ts := s.autoTS.Load()
	s.autoMu.Unlock()
	if ts < s.discard.Load() {
		return nil, 0, fmt.Errorf("kv: begin at ts %d: %w", ts, ErrSnapshotTooOld)
	}
	return &Txn{t: s.db.NewTransactionAt(ts, false), managed: true}, ts, nil
}

// CommitTxn lands a write transaction that read at startTS: ops are its
// row writes, reads the keys its writes depend on but do not write,
// vertices the vertices whose every row it depends on (a vertex delete:
// see VertexRead), and counters the statistics deltas it accumulated.
//
// First committer wins. A key in ops or reads with a version newer than
// startTS was written by somebody who committed after this transaction
// began, and the commit fails with ErrConflict, writing nothing. Counters
// are never checked -- they would make every pair of creates conflict --
// and are added to whatever the counter holds at commit time, so
// concurrent transactions add up exactly (floored at zero).
//
// The check and the write are one step under autoMu, so two transactions
// cannot both pass the check. Managed, the commit lands at a fresh tick of
// the auto counter, above every start timestamp BeginTxn has handed out
// and every earlier commit. Unmanaged, it is one Badger Update, and
// Badger's own conflict detection still applies on top (its ErrConflict
// is the same sentinel).
//
// The commit is on disk when CommitTxn returns: it has no raft log behind
// it, and a client told it committed must find it after a power cut. A
// failed sync is an error, though the commit is visible: nobody may be
// told it is safe.
//
// It returns the commit timestamp: managed, the tick the commit landed
// at; unmanaged, where Badger keeps its own, zero.
func (s *Store) CommitTxn(startTS uint64, ops []Op, reads [][]byte, vertices []VertexRead, counters map[string]int64) (uint64, error) {
	body := func(x *Txn) error {
		for _, k := range checkedKeys(ops, reads) {
			ts, found, err := x.latestVersion(k)
			if err != nil {
				return err
			}
			if found && ts > startTS {
				return fmt.Errorf("kv: key written at %d after the transaction's start %d: %w", ts, startTS, ErrConflict)
			}
		}
		for _, v := range vertices {
			if err := x.checkVertex(v, startTS); err != nil {
				return err
			}
		}
		for _, op := range ops {
			var err error
			if op.Delete {
				err = x.Delete(op.Key)
			} else {
				err = x.Set(op.Key, op.Val)
			}
			if err != nil {
				return err
			}
		}
		keys := make([]string, 0, len(counters))
		for k, d := range counters {
			if d != 0 {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			n, err := x.counter([]byte(k))
			if err != nil {
				return err
			}
			v := int64(n) + counters[k]
			if v < 0 {
				v = 0
			}
			if err := x.SetCounter([]byte(k), uint64(v)); err != nil {
				return err
			}
		}
		return nil
	}

	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	if !s.managed {
		if err := s.Update(body); err != nil {
			return 0, err
		}
		return 0, s.syncCommit()
	}
	commitTS := s.autoTS.Add(1)
	t := s.db.NewTransactionAt(math.MaxUint64, true)
	defer t.Discard()
	if err := body(&Txn{t: t, managed: true}); err != nil {
		return 0, err
	}
	if err := s.write(func() error { return t.CommitAt(commitTS, nil) }); err != nil {
		return 0, err
	}
	return commitTS, s.syncCommit()
}

// syncCommit makes a commit durable, with everything written before it: the
// ids and the names it uses were allocated by writes of their own, unsynced.
// Callers hold autoMu.
func (s *Store) syncCommit() error {
	err := s.syncLog()
	if err == nil {
		err = s.syncSealed()
	}
	if err != nil {
		return fmt.Errorf("kv: the commit landed but could not be made durable: %w", err)
	}
	return nil
}

// syncSealed makes durable the write-ahead logs that Badger's Sync leaves
// out: Sync is only of the active memtable's, and a memtable that has
// filled up waits in memory, its log unsynced, until it is flushed. Any
// write can fill one, between a commit and its sync or between the
// allocation a commit depends on and the commit.
//
// Called after Sync. Whatever was written before Sync ran is in the log it
// synced, in an older one, synced here, or in a table that Badger synced
// before it removed the log. (A value log is synced when it fills up.)
func (s *Store) syncSealed() error {
	if s.dir == "" {
		return nil
	}
	ents, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	var ids []int
	for _, e := range ents {
		// Numbered in order; the newest is the active one.
		if num, ok := strings.CutSuffix(e.Name(), ".mem"); ok {
			id, err := strconv.Atoi(num)
			if err != nil {
				return fmt.Errorf("kv: log %s: %w", e.Name(), err)
			}
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	logs, changed := make(map[int]bool, len(ids)), len(ids) != len(s.logs)
	for i, id := range ids {
		synced, known := s.logs[id]
		changed = changed || !known
		if sealed := i < len(ids)-1; sealed && !synced {
			// Gone: flushed since it was listed.
			path := filepath.Join(s.dir, fmt.Sprintf("%05d.mem", id))
			if err := s.syncFile(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			synced = true // and it is never written again
		}
		logs[id] = synced
	}
	if changed { // the directory too: a new log, or the table that replaced one
		if err := z.SyncDir(s.dir); err != nil {
			return err
		}
	}
	s.logs = logs
	return nil
}

// msyncFile writes a memory-mapped file's pages to disk.
func msyncFile(path string) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil || st.Size() == 0 {
		return err
	}
	b, err := z.Mmap(f, false, st.Size())
	if err != nil {
		return err
	}
	return errors.Join(z.Msync(b), z.Munmap(b))
}

// LastCommit is the newest timestamp BeginTxn could hand out now: nothing
// at or below it is still in flight, and no later transaction starts below
// it. Managed stores only.
func (s *Store) LastCommit() uint64 {
	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	return s.autoTS.Load()
}

// VertexRead is a validated read of everything a vertex owns: its stub,
// properties, both adjacency halves it holds, and its label-index rows.
//
// A vertex delete needs it. The delete removes the rows it can see, and
// a concurrent transaction may ADD rows the delete cannot see -- an edge to
// the vertex, a property, a label -- writing keys the delete never wrote.
// Such a write checks the vertex's stub (a read), which catches a delete
// that committed first; this catches the other order, where the dependent
// write committed first and the delete would otherwise leave its rows
// dangling. Concurrent dependent writes do not conflict with each other.
//
// LabelsOnly narrows it to the label-index rows: a write that depends on
// which labels the vertex carries (the ext-id dictionary, when the id
// changes) without conflicting with concurrent edges or properties.
type VertexRead struct {
	PID        uint32
	VID        uint64
	LabelsOnly bool
}

// checkVertex fails with ErrConflict if any row v owns has a version
// newer than startTS.
func (x *Txn) checkVertex(v VertexRead, startTS uint64) error {
	key, ts, found, err := x.VertexVersionAfter(v, startTS)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("kv: vertex %d: %x written at %d after the transaction's start %d: %w",
			v.VID, key, ts, startTS, ErrConflict)
	}
	return nil
}

// VertexPrefixes are the key prefixes of every row v owns that is keyed by
// vertex: its stub, properties and both adjacency halves (none for a
// labels-only read). Its label-index rows are keyed label first and are
// not among them.
func VertexPrefixes(v VertexRead) [][]byte {
	if v.LabelsOnly {
		return nil
	}
	out := make([][]byte, 0, 4)
	for _, tag := range []Tag{TagVertexStub, TagVertexProp, TagAdjOut, TagAdjIn} {
		out = append(out, binary.BigEndian.AppendUint64(PartitionTagPrefix(v.PID, tag), v.VID))
	}
	return out
}

// VertexVersionAfter finds a version newer than startTS, tombstones
// included, on any row v owns: found reports one, with its key and
// version. It needs a transaction that sees every version (a commit's, or
// an apply's at the newest timestamp).
//
// The label index is keyed by label first, so it is checked per label:
// every label the partition has a cardinality for, read now -- under the
// commit, so a label another transaction just gave the vertex is counted
// already, its counter landing with its row.
func (x *Txn) VertexVersionAfter(v VertexRead, startTS uint64) (key []byte, ts uint64, found bool, err error) {
	for _, prefix := range VertexPrefixes(v) {
		if key, ts, found, err = x.newerUnder(prefix, startTS); err != nil || found {
			return key, ts, found, err
		}
	}
	var labels []uint16
	if err := x.ForEachLabelCount(v.PID, func(l uint16, _ uint64) error {
		labels = append(labels, l)
		return nil
	}); err != nil {
		return nil, 0, false, err
	}
	for _, l := range labels {
		k := LabelIndexKey(v.PID, l, v.VID)
		ts, ok, err := x.latestVersion(k)
		if err != nil {
			return nil, 0, false, err
		}
		if ok && ts > startTS {
			return k, ts, true, nil
		}
	}
	return nil, 0, false, nil
}

// newerUnder finds a version of a key under prefix newer than startTS,
// tombstones included.
func (x *Txn) newerUnder(prefix []byte, startTS uint64) ([]byte, uint64, bool, error) {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.AllVersions = true
	opts.PrefetchValues = false
	it := x.t.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		if ts := it.Item().Version(); ts > startTS {
			return it.Item().KeyCopy(nil), ts, true, nil
		}
	}
	return nil, 0, false, nil
}

// checkedKeys is every key a commit conflict-checks, each once.
func checkedKeys(ops []Op, reads [][]byte) [][]byte {
	seen := make(map[string]bool, len(ops)+len(reads))
	out := make([][]byte, 0, len(ops)+len(reads))
	for _, op := range ops {
		if !seen[string(op.Key)] {
			seen[string(op.Key)] = true
			out = append(out, op.Key)
		}
	}
	for _, k := range reads {
		if !seen[string(k)] {
			seen[string(k)] = true
			out = append(out, k)
		}
	}
	return out
}
