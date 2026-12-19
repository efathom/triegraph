package kv

import (
	"bytes"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/skl"
)

// Store is the per-node Badger instance (spec §4.2): one LSM per node,
// partition-prefixed keys, value log for large values, MVCC retained for
// the backup window. Raft durability lives in a separate WAL store, so
// SyncWrites stays off here (the TiKV raftdb/kvdb split).
//
// Transaction mode is chosen at Open and cannot change afterwards:
//
//   - Unmanaged (the default): Badger assigns commit timestamps itself.
//     Writes go through Update; reads see the latest committed state. This
//     is the single-node/test path.
//   - Managed: timestamps come from the caller (in production, the TSO of
//     spec §5.3). Writes go through UpdateAt, reads may be pinned to any
//     timestamp, and incremental backup from a timestamp works. This is the
//     mode the snapshot-isolation read path of spec §7.3 requires.
//
// Badger's managed-only entry points PANIC when the DB was opened
// unmanaged (and vice versa), so every mode-sensitive call below is guarded
// and returns ErrUnmanaged/ErrManaged instead.
type Store struct {
	db      *badger.DB
	managed bool

	// memo holds one value per key for the life of the store; see Memo.
	memoMu sync.Mutex
	memo   map[any]any

	// discard is the safe point: no read below it is answered, because
	// the versions it would need may already have been reclaimed. See
	// SetDiscardBelow. discardMu orders the setters, so the value only
	// moves forward; readers load it without the lock.
	discard   atomic.Uint64
	discardMu sync.Mutex

	// autoTS is the commit counter UpdateAuto uses on a managed store.
	// Seeded from MaxVersion at open; see UpdateAuto for why.
	autoTS atomic.Uint64
	// syncLog syncs Badger's active logs, and syncFile one sealed one:
	// db.Sync and msyncFile, except in a test. See syncCommit, which keeps
	// in logs which sealed ones it has synced, under autoMu.
	syncLog  func() error
	syncFile func(path string) error
	logs     map[int]bool
	// dir is where the store is; empty in memory.
	dir string
	// closing is set as Close begins, so that a writer waiting in
	// PaceWrites stops waiting on a store that is going away.
	closing atomic.Bool
	// closeMu and closed keep Sync, DropPrefix and RunValueLogGC off a
	// closed Badger, whose Sync dereferences a memtable Close has freed (a
	// nil-pointer panic, or a hang): each holds closeMu for reading, and
	// Close marks the store closed under it before closing Badger.
	closeMu sync.RWMutex
	closed  bool
	// autoMu serialises UpdateAuto on a managed store; see there.
	autoMu sync.Mutex

	// dropMu serialises bulk prefix drops against writes.
	//
	// Badger's DropPrefix stops the write goroutine BEFORE it takes the read
	// timestamp it needs (prepareToDrop, then filterPrefixesToDrop -> View ->
	// readTs). A commit already in flight is then stranded: its callback waits
	// for the writer that was just stopped to drain its request, so it never
	// marks the transaction done, so the read timestamp never advances. The
	// drop waits for that watermark forever, and because readTs gates every
	// transaction, so does every later read and write on the store.
	//
	// Observed as a 10-minute CI hang with the write goroutine absent from the
	// dump entirely. Holding this for the duration of each write, and
	// exclusively across the drop, means there is no in-flight commit for the
	// drop to strand. It costs nothing in stall time: Badger already blocks
	// writes store-wide for the length of a DropPrefix, which is what
	// MaxBlockedWriteWait exists to wait out.
	dropMu sync.RWMutex

	// lastGCErr records the most recent value-log GC failure as a string
	// (atomic.Value needs one concrete type; errors vary). A failed pass
	// is retried on the next tick, so this is diagnostics for LastGCError,
	// not state the janitor acts on.
	lastGCErr atomic.Value // string
}

// write runs a Badger write under the drop guard. Every path that commits
// must go through this; see dropMu.
func (s *Store) write(fn func() error) error {
	s.dropMu.RLock()
	defer s.dropMu.RUnlock()
	return fn()
}

type Options struct {
	Dir            string
	BlockCacheSize int64 // bytes; bounded per spec §5.2
	ValueThreshold int64 // values below stay in the LSM tree
	NumCompactors  int
	InMemory       bool // tests

	// MemTableSize bounds the in-memory write buffer before it is flushed
	// to an SST (spec §5.2: memory is bounded, not best-effort). It also
	// determines when PartitionSize starts reporting anything: an unflushed
	// partition has no tables and estimates to zero.
	MemTableSize int64

	// NumMemtables is how many full memtables Badger keeps waiting to be
	// flushed before it stalls writes; 0 keeps Badger's default of 5.
	NumMemtables int

	// Managed opens the DB in externally-timestamped mode. Required for
	// snapshot reads at an explicit ts and for incremental backup.
	Managed bool
}

func (o *Options) withDefaults() Options {
	out := *o
	if out.ValueThreshold == 0 {
		out.ValueThreshold = 1 << 10 // 1 KiB (spec §4.2)
		if out.InMemory {
			// An in-memory store has no value log to spill to, so Badger
			// refuses any value above the threshold outright rather than
			// writing it out of line. Leaving the on-disk figure here
			// makes the two modes silently non-interchangeable: an LDBC
			// Post body of 2 KB stores fine on disk and fails in memory,
			// which matters because most of this repository's tests run
			// in memory. Badger caps the threshold at 1 MiB.
			out.ValueThreshold = 1 << 20
		}
	}
	if out.NumCompactors == 0 {
		out.NumCompactors = 4
	}
	if out.BlockCacheSize == 0 {
		out.BlockCacheSize = 1 << 30
	}
	if out.MemTableSize == 0 {
		out.MemTableSize = 64 << 20 // Badger's default, stated rather than inherited
	}
	return out
}

var (
	// ErrUnmanaged is returned by an operation that needs externally
	// supplied timestamps on a Store opened without Options.Managed.
	ErrUnmanaged = errors.New("kv: store is not in managed mode (open with Options.Managed)")
	// ErrManaged is returned by an operation that assigns its own commit
	// timestamp on a Store opened with Options.Managed.
	ErrManaged = errors.New("kv: store is in managed mode (use UpdateAt)")
)

// ModeFile is the marker recording a data directory's mode: "managed" or
// "unmanaged". See ResolveMode.
const ModeFile = "store-mode"

func modeName(managed bool) string {
	if managed {
		return "managed"
	}
	return "unmanaged"
}

// LegacyManagedFile is the marker `triegraph-bench load --managed` wrote
// before ModeFile existed: present means managed. It is read as a ModeFile
// saying "managed" wherever a directory's mode is looked up.
const LegacyManagedFile = "MANAGED"

// ErrNoMode is a new directory with neither an explicit mode nor a default
// to take: nothing here can say which mode it must be created in.
var ErrNoMode = errors.New("kv: a new data directory needs an explicit mode")

// DirState is what a data directory says about its mode before it opens.
type DirState int

const (
	// DirNew is absent or empty: its mode is still to be chosen.
	DirNew DirState = iota
	// DirMarked carries a ModeFile (or a LegacyManagedFile).
	DirMarked
	// DirLegacy holds data and no marker: it predates the marker.
	DirLegacy
)

// StoredMode reads dir's mode without changing anything: whether it is new,
// marked (and then managed says which mode) or legacy data without a
// marker. A marker write that a crash interrupted leaves ModeFile+".tmp"
// behind; it is ignored here, so the directory still reads as new.
func StoredMode(dir string) (state DirState, managed bool, err error) {
	path := filepath.Join(dir, ModeFile)
	b, err := os.ReadFile(path)
	switch {
	case err == nil:
		switch m := strings.TrimSpace(string(b)); m {
		case "managed":
			return DirMarked, true, nil
		case "unmanaged":
			return DirMarked, false, nil
		default:
			return 0, false, fmt.Errorf("kv: %s holds %q, want managed or unmanaged", path, m)
		}
	case !errors.Is(err, fs.ErrNotExist):
		return 0, false, fmt.Errorf("kv: read %s: %w", path, err)
	}
	if _, err := os.Stat(filepath.Join(dir, LegacyManagedFile)); err == nil {
		return DirMarked, true, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, false, fmt.Errorf("kv: read data directory: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, false, fmt.Errorf("kv: read data directory: %w", err)
	}
	for _, e := range entries {
		if e.Name() != ModeFile+".tmp" {
			return DirLegacy, false, nil
		}
	}
	return DirNew, false, nil
}

// ResolveMode decides whether the store in dir opens managed, and on a new
// directory records the decision in its ModeFile marker.
//
// A managed and an unmanaged Badger directory are not interchangeable, so
// a directory's mode is fixed when it is created and the marker, not the
// configuration, says what it is from then on:
//
//   - A new directory (absent, or empty) takes explicit if set, else dflt,
//     and is marked. The marker is written before Badger opens the
//     directory, so a store never exists unmarked. With neither, the
//     answer is ErrNoMode: the caller had no default it could vouch for.
//   - A marked directory (ModeFile, or the bench's LegacyManagedFile)
//     takes its marker's mode. An explicit setting that contradicts it is
//     refused, naming both.
//   - A directory holding data without a marker predates the marker: it is
//     unmanaged unless explicit says otherwise, and is left unmarked, since
//     nothing here can tell what Badger wrote into it.
//
// An in-memory store has no directory: explicit if set, else dflt.
func ResolveMode(dir string, inMemory bool, explicit, dflt *bool) (bool, error) {
	choose := func() (bool, error) {
		switch {
		case explicit != nil:
			return *explicit, nil
		case dflt != nil:
			return *dflt, nil
		}
		return false, ErrNoMode
	}
	if inMemory || dir == "" {
		return choose()
	}
	state, marked, err := StoredMode(dir)
	if err != nil {
		return false, err
	}
	switch state {
	case DirMarked:
		if explicit != nil && *explicit != marked {
			marker := ModeFile
			if _, err := os.Stat(filepath.Join(dir, ModeFile)); err != nil {
				marker = LegacyManagedFile
			}
			return false, fmt.Errorf("kv: data directory %s is %s (its %s file) and the configuration asks for %s; "+
				"a directory's mode cannot change -- reload the data into a new directory to convert it",
				dir, modeName(marked), marker, modeName(*explicit))
		}
		return marked, nil
	case DirLegacy:
		if explicit != nil {
			return *explicit, nil
		}
		return false, nil
	}
	managed, err := choose()
	if err != nil {
		return false, err
	}
	if err := MarkMode(dir, managed); err != nil {
		return false, err
	}
	return managed, nil
}

// MarkMode writes dir's ModeFile, durably: written aside, synced, renamed
// into place, and the directory synced, so a crash leaves either no marker
// (perhaps a stray ModeFile+".tmp", which StoredMode ignores) or the whole
// marker. ResolveMode marks a new directory; a loader marks the directory
// it loaded in the mode it chose.
func MarkMode(dir string, managed bool) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("kv: create data directory: %w", err)
	}
	path := filepath.Join(dir, ModeFile)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("kv: write %s: %w", path, err)
	}
	_, err = f.WriteString(modeName(managed) + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("kv: write %s: %w", path, err)
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("kv: sync data directory: %w", err)
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("kv: sync data directory: %w", err)
	}
	return nil
}

func Open(opts Options) (*Store, error) {
	o := opts.withDefaults()
	bo := badger.DefaultOptions(o.Dir).
		WithValueThreshold(o.ValueThreshold).
		WithNumCompactors(o.NumCompactors).
		WithBlockCacheSize(o.BlockCacheSize).
		WithMemTableSize(o.MemTableSize).
		WithSyncWrites(false). // Raft WAL provides durability
		WithInMemory(o.InMemory).
		WithLogger(nil) // route through our obs layer in prod
	if o.NumMemtables > 0 {
		bo = bo.WithNumMemtables(o.NumMemtables)
	}

	var (
		db  *badger.DB
		err error
	)
	if o.Managed {
		// No Badger conflict detection on a managed store. Every write to
		// one is ordered elsewhere -- by raft and the transaction locks, or
		// by UpdateAuto's mutex -- and Badger's conflict bookkeeping asserts
		// that each commit is at or above the discard timestamp, which a
		// replicated write need not be: a direct commit lands at its
		// commitTS, a moved or installed row at the version it had (and a
		// managed WriteBatch commits at version 0 regardless). With it on,
		// the first split, merge or snapshot install after a query set the
		// discard timestamp ended the process.
		bo = bo.WithDetectConflicts(false)
		db, err = badger.OpenManaged(bo)
	} else {
		db, err = badger.Open(bo)
	}
	if err != nil {
		return nil, fmt.Errorf("kv: open badger: %w", err)
	}
	st := &Store{db: db, managed: o.Managed, syncLog: db.Sync, syncFile: msyncFile}
	if !o.InMemory {
		st.dir = o.Dir
	}
	if o.Managed {
		st.autoTS.Store(db.MaxVersion())
	}
	return st, nil
}

func (s *Store) Close() error {
	s.closing.Store(true)
	s.closeMu.Lock()
	s.closed = true
	s.closeMu.Unlock()
	return s.db.Close()
}

// ErrClosed is returned by a call that arrives after the store is closed.
var ErrClosed = errors.New("kv: store is closed")

// Sync makes every committed write durable. The store runs without fsync
// per commit, so a caller that must not rely on a write surviving a crash
// calls it first. It is the same on a managed and an unmanaged store. On a
// closed store it returns ErrClosed: a background pass can outlive the
// store it syncs.
func (s *Store) Sync() error {
	s.closeMu.RLock()
	defer s.closeMu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return s.db.Sync()
}

// Managed reports whether the store was opened in managed mode.
func (s *Store) Managed() bool { return s.managed }

// UpdateAuto runs one write transaction on either kind of store.
//
// Unmanaged, it is Update. Managed, it stamps the write with a local
// counter -- which is sound ONLY where there is nothing to order against:
// a single-node store, or a single partition with no PD. A cluster with
// several partitions must not use this, because a local counter does not
// order across partitions and the failure is silent; cluster.Node takes
// its timestamps from PD instead.
//
// The counter is seeded from the store's highest existing version at
// open. Starting from zero over data written at higher timestamps would
// stamp new writes underneath it, where no read at a current timestamp
// can see them: accepted, acknowledged and gone.
//
// Managed writes are serialised. Simulate reads at "latest" and the
// apply is a blind write, so nothing detects that two callers read the
// same counter and both wrote n+1 -- unmanaged, Badger's own conflict
// check would fail the second. The bulk loader commits from several
// goroutines at once, and two of them minting a vertex for two never-seen
// endpoints would hand both endpoints the same vid. The lock costs the
// concurrent commits, not the overlap between parsing and committing,
// which is where most of the loader's speed-up comes from.
//
// The lock is not re-entrant, so fn must not call UpdateAuto. The one
// caller that writes from inside a write closure -- the catalog, minting
// a name from CREATE -- reads nothing from the store in doing so and
// uses SetAuto, which takes no lock.
func (s *Store) UpdateAuto(fn func(*Txn) error) error {
	if !s.managed {
		return s.Update(fn)
	}
	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	ops, err := s.Simulate(fn)
	if err != nil {
		return err
	}
	return s.ApplyOpsAt(s.autoTS.Add(1), ops)
}

// SetAuto writes one key at the next auto timestamp, blind: no read, so
// nothing to serialise against, and safe to call from inside an
// UpdateAuto closure. On an unmanaged store it is a one-op batch.
//
// Blind is the contract. A caller that decided the value by reading the
// store must use UpdateAuto, or two callers can decide from the same
// stale read and the second write silently wins.
func (s *Store) SetAuto(key, val []byte) error {
	op := Op{Key: append([]byte(nil), key...), Val: append([]byte(nil), val...)}
	if !s.managed {
		return s.ApplyOps([]Op{op})
	}
	return s.ApplyOpsAt(s.autoTS.Add(1), []Op{op})
}

// UpdateAt (single-partition txns commit through the Raft apply path in
// production; direct Update is the single-node/test path).
func (s *Store) Update(fn func(*Txn) error) error {
	if s.managed {
		return ErrManaged
	}
	return s.write(func() error {
		return s.db.Update(func(t *badger.Txn) error { return fn(&Txn{t: t, managed: s.managed}) })
	})
}

// UpdateAt runs fn in a read-write transaction committed at commitTs.
// Managed stores only.
func (s *Store) UpdateAt(commitTs uint64, fn func(*Txn) error) error {
	if !s.managed {
		return ErrUnmanaged
	}
	t := s.db.NewTransactionAt(commitTs, true)
	defer t.Discard()
	if err := fn(&Txn{t: t, managed: s.managed}); err != nil {
		return err
	}
	return s.write(func() error { return t.CommitAt(commitTs, nil) })
}

// ViewAt runs fn in a read-only transaction pinned at ts — the
// snapshot-isolation read path for queries and analytics (spec §7.3).
// Pass ts=0 for "latest", which works in either mode; a specific ts
// requires a managed store.
func (s *Store) ViewAt(ts uint64, fn func(*Txn) error) error {
	// Refused rather than answered. Below the discard timestamp the
	// versions this read needs may already be reclaimed, and answering
	// from whatever survived would be a wrong answer presented as a
	// correct one.
	if ts != 0 && ts < s.discard.Load() {
		return fmt.Errorf("kv: read at ts %d: %w", ts, ErrSnapshotTooOld)
	}
	if ts == 0 {
		return s.db.View(func(t *badger.Txn) error { return fn(&Txn{t: t, managed: s.managed}) })
	}
	if !s.managed {
		return fmt.Errorf("kv: read at ts=%d: %w", ts, ErrUnmanaged)
	}
	t := s.db.NewTransactionAt(ts, false)
	defer t.Discard()
	return fn(&Txn{t: t, managed: s.managed})
}

// Txn wraps a Badger transaction with graph-aware helpers.
type Txn struct {
	t *badger.Txn
	// managed mirrors the owning Store, for operations (LatestVersion) that
	// Badger only supports on a managed DB.
	managed bool

	// overlay, when set, is a write transaction's buffer merged into every
	// read. See SetOverlay.
	overlay Overlay

	// deferred, when non-nil, collects counter bumps instead of applying
	// them. See DeferCounters.
	deferred map[string]uint64

	// touched records every vertex whose adjacency this transaction wrote.
	// A Tier-1 snapshot is only complete for vertices nobody has written
	// since it was built, so the node reads this after commit to know which
	// vertices must fall through to Badger.
	touched []uint64

	// ops records the key/value effects of this transaction when recording is
	// on. Replication needs the effects, not the closure: a closure that
	// allocates a vertex id would allocate a different one on every replica.
	ops       []Op
	recording bool
	// reads records what a recording transaction READ, keyed so each key
	// is recorded once, as of its first read, and never after this
	// transaction itself wrote it. Replication carries the record so
	// every replica can check, in log order, that the state the closure
	// decided from is the state it is being applied to. See Read.
	reads       []Read
	recordReads bool
	seen        map[string]struct{}
	written     map[string]struct{}
}

// Read is one thing a recording transaction read, and a fingerprint of
// what it found. Two replicas holding the same bytes fingerprint the same
// way, which is what lets a check made independently on each replica
// reach the same verdict.
//
// A POINT read is Key with the FNV-1a hash of the value, or Absent. A
// RANGE read -- a scan -- is Prefix, Seek and Upto with a hash over every
// key and value the scan visited: Seek is where it started (nil: the
// prefix's start), Upto the last key it visited before its caller stopped
// it (nil: it ran to the end of the prefix). A key inserted, removed or
// changed inside that window changes the hash; one past Upto does not
// matter, because the closure never saw that far.
type Read struct {
	Key    []byte
	Hash   uint64
	Absent bool

	// Range marks a scan. An explicit flag, not "Prefix != nil": a scan
	// over the empty prefix (the whole store) has no bytes to be non-nil,
	// and the wire and the copy in Reads both turn an empty slice into
	// nil. Without the flag such a read came back as a point read of the
	// empty key, which Badger refuses -- and that refusal, not being a
	// verdict, stopped the group on every replica.
	Range  bool
	Prefix []byte
	Seek   []byte
	Upto   []byte
}

// IsRange reports whether the read was a scan.
func (r Read) IsRange() bool { return r.Range }

// rescan replays a range read's window and hashes what is there now.
func (x *Txn) rescan(r Read) (uint64, error) {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = r.Prefix
	it := x.t.NewIterator(opts)
	defer it.Close()
	h := fnv.New64a()
	if r.Seek != nil {
		it.Seek(r.Seek)
	} else {
		it.Rewind()
	}
	for ; it.ValidForPrefix(r.Prefix); it.Next() {
		item := it.Item()
		v, err := item.ValueCopy(nil)
		if err != nil {
			return 0, err
		}
		k := item.Key()
		_, _ = h.Write(k)
		_, _ = h.Write(v)
		if r.Upto != nil && bytes.Compare(k, r.Upto) >= 0 {
			break
		}
	}
	return h.Sum64(), nil
}

// fingerprint hashes a value for Read.
func fingerprint(v []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(v)
	return h.Sum64()
}

// Reads returns the recorded reads. Each is a fresh slice, as Ops.
func (x *Txn) Reads() []Read {
	out := make([]Read, len(x.reads))
	for i, r := range x.reads {
		out[i] = Read{
			Key: append([]byte(nil), r.Key...), Hash: r.Hash, Absent: r.Absent,
			Range:  r.Range,
			Prefix: append([]byte(nil), r.Prefix...), Seek: append([]byte(nil), r.Seek...),
			Upto: append([]byte(nil), r.Upto...),
		}
	}
	return out
}

// RecordReads turns on read recording as well as effect recording.
func (x *Txn) RecordReads() { x.recording, x.recordReads = true, true }

func (x *Txn) recordRead(key, val []byte, absent bool) {
	if !x.recordReads {
		return
	}
	if x.seen == nil {
		x.seen, x.written = map[string]struct{}{}, map[string]struct{}{}
	}
	k := string(key)
	if _, ok := x.written[k]; ok {
		return // its own write, not the store's state
	}
	if _, ok := x.seen[k]; ok {
		return
	}
	x.seen[k] = struct{}{}
	r := Read{Key: append([]byte(nil), key...), Absent: absent}
	if !absent {
		r.Hash = fingerprint(val)
	}
	x.reads = append(x.reads, r)
}

// scanRecorder hashes what a scan visits, for a range Read. Nil when the
// transaction is not recording reads, and every method is then a no-op.
type scanRecorder struct {
	h    hash.Hash64
	last []byte
	n    int
}

func (x *Txn) newScanRecorder() *scanRecorder {
	if !x.recordReads {
		return nil
	}
	return &scanRecorder{h: fnv.New64a()}
}

func (r *scanRecorder) visit(k, v []byte) {
	if r == nil {
		return
	}
	_, _ = r.h.Write(k)
	_, _ = r.h.Write(v)
	r.last = append(r.last[:0], k...)
	r.n++
}

// done records the scan. exhausted says the scan ran to the end of its
// prefix; otherwise the caller stopped it at the last visited key.
func (x *Txn) recordScan(r *scanRecorder, prefix, seek []byte, exhausted bool) {
	if r == nil {
		return
	}
	rd := Read{
		Range:  true,
		Prefix: append([]byte(nil), prefix...),
		Hash:   r.h.Sum64(),
	}
	if seek != nil {
		rd.Seek = append([]byte(nil), seek...)
	}
	if !exhausted && r.n > 0 {
		rd.Upto = append([]byte(nil), r.last...)
	}
	x.reads = append(x.reads, rd)
}

func (x *Txn) recordWrite(key []byte) {
	if !x.recordReads {
		return
	}
	if x.written == nil {
		x.seen, x.written = map[string]struct{}{}, map[string]struct{}{}
	}
	x.written[string(key)] = struct{}{}
}

// CheckReads reports whether every recorded read still describes the
// store: the same value, or still absent. A mismatch means the state a
// closure decided from has moved.
func (s *Store) CheckReads(reads []Read) (bool, error) {
	ok := true
	err := s.ViewAt(0, func(x *Txn) error {
		for _, r := range reads {
			if r.IsRange() {
				h, err := x.rescan(r)
				if err != nil {
					return err
				}
				if h != r.Hash {
					ok = false
					return nil
				}
				continue
			}
			v, err := x.Get(r.Key)
			switch {
			case errors.Is(err, ErrNotFound):
				if !r.Absent {
					ok = false
					return nil
				}
			case err != nil:
				return err
			default:
				if r.Absent || fingerprint(v) != r.Hash {
					ok = false
					return nil
				}
			}
		}
		return nil
	})
	return ok, err
}

// Touched reports the vertices whose adjacency this transaction wrote, in
// write order and possibly with repeats. Valid until Discard.
//
// The copy is required: the caller (Tier-1 invalidation) retains the slice
// past commit, and the next write on a reused Txn would otherwise rewrite
// the vertices it thought were settled.
func (x *Txn) Touched() []uint64 { return append([]uint64(nil), x.touched...) }

// Record turns on effect recording. Reads still go through the underlying
// transaction, so a closure can read what it has written.
func (x *Txn) Record() { x.recording = true }

// Ops returns the recorded effects in the order they were applied. Each Op
// is a fresh slice: the caller (replication) holds the batch past commit,
// and aliasing x.ops would let a later recorded write rewrite history.
func (x *Txn) Ops() []Op {
	out := make([]Op, len(x.ops))
	for i, o := range x.ops {
		out[i] = Op{
			Key:    append([]byte(nil), o.Key...),
			Val:    append([]byte(nil), o.Val...),
			Delete: o.Delete,
		}
	}
	return out
}

// Discard aborts the transaction, releasing its resources. Idempotent.
func (x *Txn) Discard() { x.t.Discard() }

// NewReadTxn opens a read transaction that the caller must Discard. It is
// the persistent-snapshot path for a Result that outlives a single ViewAt
// (a Bolt query streams rows after the plan is compiled).
func (s *Store) NewReadTxn(ts uint64) (*Txn, error) {
	if ts != 0 && !s.managed {
		return nil, ErrUnmanaged
	}
	return &Txn{t: s.readTxn(ts), managed: s.managed}, nil
}

// readTxn opens a Badger read transaction at ts, where zero means latest
// on either kind of store.
//
// The managed case is the one to get right: Badger's plain NewTransaction
// PANICS on a managed DB ("ReadTs should not be retrieved for managed
// DB"), and every pre-managed caller passes zero. MaxUint64 is how Badger
// spells latest in managed mode.
func (s *Store) readTxn(ts uint64) *badger.Txn {
	switch {
	case !s.managed:
		return s.db.NewTransaction(false)
	case ts == 0:
		return s.db.NewTransactionAt(math.MaxUint64, false)
	default:
		return s.db.NewTransactionAt(ts, false)
	}
}

var ErrNotFound = errors.New("kv: not found")

func (x *Txn) Get(key []byte) ([]byte, error) {
	if x.overlay != nil {
		if v, deleted, ok := x.overlay.Get(key); ok {
			if deleted {
				return nil, ErrNotFound
			}
			return append([]byte(nil), v...), nil
		}
	}
	it, err := x.t.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		x.recordRead(key, nil, true)
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	v, err := it.ValueCopy(nil)
	if err == nil {
		x.recordRead(key, v, false)
	}
	return v, err
}

// Set and Delete are the only two mutators in the package — every graph-aware
// helper funnels through them — so recording here captures a whole write.
//
// The copies are required. Badger retains the caller's slices until commit,
// and a recorded op that aliases a buffer its caller goes on to reuse would
// replicate whatever that buffer held last.
func (x *Txn) Set(key, val []byte) error {
	if x.recording {
		x.ops = append(x.ops, Op{
			Key: append([]byte(nil), key...),
			Val: append([]byte(nil), val...),
		})
		x.recordWrite(key)
	}
	return x.t.Set(key, val)
}

func (x *Txn) Delete(key []byte) error {
	if x.recording {
		x.ops = append(x.ops, Op{Key: append([]byte(nil), key...), Delete: true})
		x.recordWrite(key)
	}
	return x.t.Delete(key)
}

// SetEdgeLocal writes both halves of an edge under ONE partition.
//
// Correct only when src and dst are in the same partition — which is every
// single-partition store, and no crossing edge. It is named for that
// precondition because the version that was not (SetEdge) compiled, looked
// right, and quietly put the in-row in a partition that did not own it:
// OwnerVID says that row belongs to dst, so the next split moved it
// somewhere no lookup would find.
//
// Production code writes the two halves separately, each in its owner's
// partition. This exists for single-partition fixtures, where saying it in
// one call is clearer than saying it in two.
func (x *Txn) SetEdgeLocal(pid uint32, src uint64, etype uint16, dst, seq uint64, props []byte) error {
	if err := x.SetEdgeOut(pid, src, etype, dst, seq, props); err != nil {
		return err
	}
	return x.SetEdgeIn(pid, dst, etype, src, seq)
}

// SetEdgeOut writes only the forward half of an edge: the row owned by src.
//
// A cross-partition edge cannot be written with SetEdge. SetEdge puts both
// halves under one partition id, but OwnerVID says the in-row belongs to
// dst — so on a crossing edge that row sits in a partition that does not own
// it, where a split will move it somewhere no lookup will find it. The two
// halves are written separately, each in its owner's partition.
//
// IDEMPOTENT: the edge-type counter is bumped only when the adjacency row
// did not already exist. cluster.Node.Write replicates effects through Raft
// and a client whose ProposeWait timed out will retry, applying the batch
// twice; the rows survive that because Set is idempotent, but a
// double-counted statistic does not heal. plan.NewKVStats reads that
// counter to choose anchors and expansion directions, so an inflated one is
// a permanently worse plan.
//
// The counter is bumped HERE and not in SetEdgeIn, so a crossing edge is
// counted exactly once, at its source.
func (x *Txn) SetEdgeOut(pid uint32, src uint64, etype uint16, dst, seq uint64, props []byte) error {
	key := AdjOutKey(pid, src, etype, dst, seq)
	_, err := x.Get(key)
	switch {
	case err == nil:
		// Already present. Rewrite the row — properties may have changed —
		// but do not count it again.
		return x.Set(key, props)
	case !errors.Is(err, ErrNotFound):
		return err
	}
	if err := x.Set(key, props); err != nil {
		return err
	}
	x.touched = append(x.touched, src)
	return x.bumpCounter(EdgeTypeCountKey(pid, etype))
}

// SetEdgeIn writes only the reverse half: the row owned by dst.
//
// Idempotent without an existence check: it writes an empty value and keeps
// no counter, so writing it twice is already a no-op on the bytes.
func (x *Txn) SetEdgeIn(pid uint32, dst uint64, etype uint16, src, seq uint64) error {
	if err := x.Set(AdjInKey(pid, dst, etype, src, seq), nil); err != nil {
		return err
	}
	x.touched = append(x.touched, dst)
	return nil
}

// ErrConflict is Badger's write-write conflict: a transaction read a key
// that another committed after it started. It is the ordinary outcome of
// two concurrent commits touching one counter, and a caller that can
// re-run its closure against the new state should simply retry.
var ErrConflict = badger.ErrConflict

// ErrSnapshotTooOld is returned by a read below the discard timestamp:
// the versions it would need may already have been reclaimed, so the
// answer would be silently wrong rather than merely old.
var ErrSnapshotTooOld = errors.New("kv: read timestamp is below the discard timestamp")

// SetDiscardBelow tells the store that no reader will ask for a timestamp
// below ts, which is what lets compaction reclaim superseded versions.
//
// Without it a managed store keeps EVERY version forever: Badger cannot
// know which past timestamps a future read might name, so it must assume
// all of them. The read cost of a versioned key grows with its version
// count, so unbounded retention is unbounded read cost -- the same
// property the Percolator route was rejected for.
//
// The caller owns the safe point. It must be at or below the oldest read
// timestamp any in-flight or future reader can use, or a reader will ask
// for a snapshot that no longer exists.
//
// It only moves forward: a value at or below the current one is ignored.
// Lowering it would declare readable a snapshot whose versions compaction
// may already have reclaimed, and concurrent callers that each computed a
// safe point must not leave the smaller one standing.
func (s *Store) SetDiscardBelow(ts uint64) {
	s.discardMu.Lock()
	defer s.discardMu.Unlock()
	if ts <= s.discard.Load() {
		return
	}
	s.discard.Store(ts)
	s.db.SetDiscardTs(ts)
}

// DiscardBelow is the current safe point.
func (s *Store) DiscardBelow() uint64 { return s.discard.Load() }

// RunValueLogGC is invoked by the node's janitor loop (spec §4.5).
func (s *Store) RunValueLogGC() error {
	s.closeMu.RLock()
	defer s.closeMu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return s.db.RunValueLogGC(0.5)
}

// StreamTo writes a backup to w (spec §14.3). since == 0 takes a full
// backup in either mode; an incremental backup from a timestamp needs a
// managed store, because only there do timestamps mean anything to the
// caller.
func (s *Store) StreamTo(w io.Writer, since uint64) error {
	var st *badger.Stream
	switch {
	case s.managed:
		// since is a LOWER bound on versions (Backup filters version > since),
		// so the snapshot must be read at the newest version, not at since —
		// reading at since caps the snapshot exactly where the filter starts
		// and every incremental backup comes back empty.
		st = s.db.NewStreamAt(s.db.MaxVersion())
	case since == 0:
		st = s.db.NewStream()
	default:
		return fmt.Errorf("kv: incremental backup from ts=%d: %w", since, ErrUnmanaged)
	}
	st.LogPrefix = "triegraph.backup"
	_, err := st.Backup(w, since)
	return err
}

// MemoryStats is what a store holds in memory that its options bound, and
// the bounds. Badger caches blocks up to BlockCacheLimit, and keeps up to
// NumMemtables full memtables plus the one being written before it stalls
// writes; each takes MemTableArena bytes, which is MemTableSize plus room
// Badger reserves for one batch. L0Tables is how many tables wait in level
// 0 for compaction, and L0Stall is the count at which Badger stalls writes
// until compaction catches up. CompactionDue says some level is over its
// target, so a compaction is running or about to.
type MemoryStats struct {
	BlockCacheBytes, BlockCacheLimit uint64
	MemTableSize, MemTableArena      uint64
	NumMemtables                     int
	L0Tables, L0Stall                int
	CompactionDue                    bool
}

// MemTableArena is the memory one memtable of memTableSize takes: Badger's
// arenaSize, which it does not export, the size plus 15% for one batch and
// a skiplist node for each entry of it.
func MemTableArena(memTableSize int64) uint64 {
	batch := 15 * memTableSize / 100
	return uint64(memTableSize + batch + batch/int64(skl.MaxNodeSize)*int64(skl.MaxNodeSize))
}

// MemoryStats reports the store's memory against its bounds. A test of a
// long operation reads it to tell a cache filling to its configured size
// from memory that grows with the data.
func (s *Store) MemoryStats() MemoryStats {
	o := s.db.Opts()
	st := MemoryStats{
		BlockCacheLimit: uint64(o.BlockCacheSize),
		MemTableSize:    uint64(o.MemTableSize),
		NumMemtables:    o.NumMemtables,
		L0Stall:         o.NumLevelZeroTablesStall,
	}
	st.MemTableArena = MemTableArena(o.MemTableSize)
	if m := s.db.BlockCacheMetrics(); m != nil {
		st.BlockCacheBytes = m.CostAdded() - m.CostEvicted()
	}
	for _, l := range s.db.Levels() {
		if l.Level == 0 {
			st.L0Tables = l.NumTables
		}
		// Badger compacts the levels whose adjusted score is at least 1.
		if l.Adjusted >= 1 {
			st.CompactionDue = true
		}
	}
	return st
}

// MaxVersion reports the highest MVCC version present (for PITR planning).
func (s *Store) MaxVersion() uint64 { return s.db.MaxVersion() }

// Janitor drives periodic compaction/GC (spec §4.5); Ring snapshot rebuild
// hooks fire from here in the full system.
func (s *Store) Janitor(stop <-chan struct{}) {
	tick := time.NewTicker(5 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			if err := s.RunValueLogGC(); err != nil {
				// Best-effort by design: the next tick retries, and
				// ErrNoRewrite (nothing to collect) is the common case,
				// not a failure. Recorded for LastGCError instead of
				// dropped, so a permanently failing GC leaves evidence.
				s.lastGCErr.Store(err.Error())
			}
		}
	}
}

// LastGCError reports the most recent value-log GC failure, or nil if the
// last pass succeeded (or none has run yet).
func (s *Store) LastGCError() error {
	if v := s.lastGCErr.Load(); v != nil {
		return errors.New(v.(string))
	}
	return nil
}

// Memo returns the value make built for key, building it on first use. It
// lets a package keep one shared object per store (a catalog per partition,
// whose id allocation must be serialised across every handle on the node)
// without a package-level registry that would outlive the store.
func (s *Store) Memo(key any, make func() (any, error)) (any, error) {
	s.memoMu.Lock()
	defer s.memoMu.Unlock()
	if v, ok := s.memo[key]; ok {
		return v, nil
	}
	v, err := make()
	if err != nil {
		return nil, err
	}
	if s.memo == nil {
		s.memo = map[any]any{}
	}
	s.memo[key] = v
	return v, nil
}

// PaceWrites holds a bulk writer back, up to limit, while level 0 holds
// PaceLevelZero or more tables. It returns how long it waited, and whether
// it gave up at the limit with level 0 still that full.
//
// Badger takes writes faster than it compacts them. A writer that never
// waits fills level 0 to its stall count, and the memtables that cannot be
// flushed meanwhile queue up behind it, each one a full arena of memory,
// with table builders for the flushes and compactions that are running
// behind. A snapshot install writes a whole partition this way, so how much
// memory it took would depend on how much there was to write. Waiting while
// level 0 is well short of the stall keeps flushes moving, so memtables do
// not queue, and the memory stays flat however much is written.
//
// The limit is for a compaction that does not come: past it, the writer
// goes on, and Badger's own stall still bounds it. A store that is closing
// is not waited on at all, and neither is anything once stop is closed:
// the writer's owner is shutting down, and must not wait behind it.
func (s *Store) PaceWrites(stop <-chan struct{}, limit time.Duration) (waited time.Duration, gaveUp bool) {
	o := s.db.Opts()
	full := PaceLevelZero(o.NumLevelZeroTables, o.NumLevelZeroTablesStall)
	began := time.Now()
	tick := time.NewTicker(paceEvery)
	defer tick.Stop()
	for !s.closing.Load() && levelZero(s) >= full {
		if time.Since(began) >= limit {
			return time.Since(began), true
		}
		select {
		case <-stop:
			return time.Since(began), false
		case <-tick.C:
		}
	}
	return time.Since(began), false
}

// PaceLevelZero is the level-0 table count at which PaceWrites waits:
// halfway from where Badger starts compacting level 0 to where it stalls
// writes, 10 with Badger's defaults of 5 and 15. Below it, compaction is
// running and flushes go through; at the stall, memtables queue.
func PaceLevelZero(trigger, stall int) int { return (trigger + stall) / 2 }

// paceEvery is how often PaceWrites looks at level 0. Reading it asks
// Badger for every level's state, under each level's lock, so not too
// often; a compaction takes far longer than this anyway.
const paceEvery = 50 * time.Millisecond

// levelZero reads how many tables wait in level 0. A variable so that a
// test can hold level 0 full as if compaction had stopped.
var levelZero = (*Store).levelZeroTables

// levelZeroTables is how many tables wait in level 0.
func (s *Store) levelZeroTables() int {
	for _, l := range s.db.Levels() {
		if l.Level == 0 {
			return l.NumTables
		}
	}
	return 0
}
