package txn

import (
	"errors"
	"testing"

	"triegraph/internal/kv"
)

// gcStore lays down a history for one key and returns the store.
// Each entry is (commitTS, kind, value); startTS is commitTS-1.
type version struct {
	commit uint64
	kind   Kind
	val    string
}

func historyOf(t *testing.T, key []byte, hist ...version) *kv.Store {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, v := range hist {
		start := v.commit - 1
		if err := s.Update(func(x *kv.Txn) error {
			if v.kind == KindPut {
				if err := x.Set(kv.DataKey(1, key, start), []byte(v.val)); err != nil {
					return err
				}
			}
			return x.Set(kv.WriteKey(1, key, v.commit),
				WriteRecord{Kind: v.kind, StartTS: start}.Encode())
		}); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func readAt(t *testing.T, s *kv.Store, key []byte, ts uint64) (string, bool) {
	t.Helper()
	var val []byte
	var ok bool
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		v, found, err := Get(x, 1, key, ts)
		val, ok = v, found
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return string(val), ok
}

func versionsOf(t *testing.T, s *kv.Store, key []byte) (writes, datas int) {
	t.Helper()
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		if err := x.ScanPrefix(kv.WritePrefix(1, key), func(_, _ []byte) error { writes++; return nil }); err != nil {
			return err
		}
		return x.ScanPrefix(kv.DataPrefix(1, key), func(_, _ []byte) error { datas++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	return
}

func runGC(t *testing.T, s *kv.Store, safe uint64) Reclaimed {
	t.Helper()
	var r Reclaimed
	if err := s.Update(func(x *kv.Txn) error {
		var err error
		r, err = GC(x, 1, safe)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return r
}

// THE invariant: after GC at safe point S, every read at or above S
// returns exactly what it returned before. Versions only a reader below S
// could have wanted are gone; nothing else changes.
func TestGCPreservesEveryReadAtOrAboveTheSafePoint(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key,
		version{10, KindPut, "v10"},
		version{20, KindPut, "v20"},
		version{30, KindPut, "v30"},
		version{40, KindPut, "v40"},
	)
	before := map[uint64]string{}
	for _, ts := range []uint64{25, 30, 35, 40, 45} {
		v, _ := readAt(t, s, key, ts)
		before[ts] = v
	}

	r := runGC(t, s, 25)

	for ts, want := range before {
		if got, _ := readAt(t, s, key, ts); got != want {
			t.Errorf("read at %d returned %q after GC, was %q before", ts, got, want)
		}
	}
	// The version a read at 25 sees is v20 (committed at 20): it must
	// survive. v10 is older than that and no reader at or above 25 can
	// ever want it: it must go. Two writes, two datas gone? No: one of
	// each -- v10's.
	if r.Writes != 1 || r.Data != 1 {
		t.Errorf("reclaimed %d writes and %d data versions, want 1 and 1 (only v10)", r.Writes, r.Data)
	}
	if w, d := versionsOf(t, s, key); w != 3 || d != 3 {
		t.Errorf("%d write records and %d data versions remain, want 3 and 3", w, d)
	}
}

// The newest version at or below the safe point is what a read AT the
// safe point sees, so it must stay even though it is below the safe
// point. Getting this off by one reclaims the version every reader at S
// is about to ask for.
func TestGCKeepsTheNewestVersionAtOrBelowTheSafePoint(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key,
		version{10, KindPut, "v10"},
		version{20, KindPut, "v20"},
	)
	runGC(t, s, 20) // safe point exactly on v20's commit
	if got, ok := readAt(t, s, key, 20); !ok || got != "v20" {
		t.Errorf("read at the safe point returned %q (ok=%v), want v20", got, ok)
	}
	if got, ok := readAt(t, s, key, 100); !ok || got != "v20" {
		t.Errorf("read above the safe point returned %q (ok=%v), want v20", got, ok)
	}
	if w, _ := versionsOf(t, s, key); w != 1 {
		t.Errorf("%d write records remain, want 1", w)
	}
}

// A committed delete at or below the safe point means every reader at or
// above it sees NOTHING for the key -- so the tombstone itself can go
// too, along with everything older. This is where a tombstone-heavy
// workload actually shrinks.
func TestGCRemovesATombstoneAndEverythingBeneathIt(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key,
		version{10, KindPut, "v10"},
		version{20, KindDelete, ""},
	)
	runGC(t, s, 30)
	if _, ok := readAt(t, s, key, 30); ok {
		t.Error("a read above a reclaimed tombstone found a value")
	}
	if w, d := versionsOf(t, s, key); w != 0 || d != 0 {
		t.Errorf("%d write records and %d data versions remain, want 0 and 0", w, d)
	}
}

// A tombstone ABOVE the safe point is live: a reader at the safe point
// still sees the value beneath it.
func TestGCKeepsATombstoneAboveTheSafePoint(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key,
		version{10, KindPut, "v10"},
		version{20, KindDelete, ""},
	)
	runGC(t, s, 15)
	if got, ok := readAt(t, s, key, 15); !ok || got != "v10" {
		t.Errorf("read at 15 returned %q (ok=%v), want v10", got, ok)
	}
	if _, ok := readAt(t, s, key, 25); ok {
		t.Error("read at 25 found a value through a tombstone")
	}
}

// Rollback records are holes, not answers: a reader walks past them. They
// carry no data and nobody can ever need one below the safe point.
func TestGCRemovesRollbacksBelowTheSafePoint(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key,
		version{10, KindPut, "v10"},
		version{20, KindRollback, ""},
		version{30, KindPut, "v30"},
	)
	r := runGC(t, s, 25)
	if got, _ := readAt(t, s, key, 25); got != "v10" {
		t.Errorf("read at 25 returned %q, want v10 (past the rollback)", got)
	}
	if r.Writes != 1 || r.Data != 0 {
		t.Errorf("reclaimed %d writes and %d data, want the rollback only (1, 0)", r.Writes, r.Data)
	}
}

// Locks are never touched. A lock is an in-flight transaction, and GC
// deciding it is stale is a decision that belongs to lock resolution,
// which knows about primaries and TTLs.
func TestGCNeverTouchesALock(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key, version{10, KindPut, "v10"})
	if err := s.Update(func(x *kv.Txn) error {
		return x.Set(kv.LockKey(1, key), Lock{
			Primary: key, StartTS: 5, Kind: KindPut, TTLMillis: 1,
		}.Encode())
	}); err != nil {
		t.Fatal(err)
	}
	runGC(t, s, 1000)
	var locked bool
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		_, ok, err := ReadLock(x, 1, key)
		locked = ok
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !locked {
		t.Error("GC removed a lock")
	}
}

// Keys are independent: one key's history must not decide another's.
func TestGCTreatsEachKeyIndependently(t *testing.T) {
	a, b := []byte("a"), []byte("b")
	s := historyOf(t, a, version{10, KindPut, "a10"}, version{20, KindPut, "a20"})
	if err := s.Update(func(x *kv.Txn) error {
		return x.Set(kv.WriteKey(1, b, 50), WriteRecord{Kind: KindPut, StartTS: 49}.Encode())
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error {
		return x.Set(kv.DataKey(1, b, 49), []byte("b50"))
	}); err != nil {
		t.Fatal(err)
	}
	runGC(t, s, 30)
	if got, _ := readAt(t, s, a, 30); got != "a20" {
		t.Errorf("a at 30 = %q, want a20", got)
	}
	if got, _ := readAt(t, s, b, 60); got != "b50" {
		t.Errorf("b at 60 = %q, want b50: another key's GC touched it", got)
	}
	if w, _ := versionsOf(t, s, b); w != 1 {
		t.Errorf("b has %d write records, want 1", w)
	}
}

// A safe point of zero reclaims nothing. It is the state before any
// reader has reported, and "nothing is pinned" must not be read as
// "everything may go".
func TestGCAtZeroReclaimsNothing(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key, version{10, KindPut, "v10"}, version{20, KindPut, "v20"})
	r := runGC(t, s, 0)
	if r.Writes != 0 || r.Data != 0 {
		t.Errorf("GC at safe point 0 reclaimed %d writes and %d data", r.Writes, r.Data)
	}
}

// GC records how far it has advanced, and a read below that must be
// REFUSED. The versions such a read would need are gone, and answering
// from whatever survived is a wrong answer that looks exactly like a
// right one -- the worst outcome available.
func TestAReadBelowTheSafePointIsRefused(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key,
		version{10, KindPut, "v10"},
		version{20, KindPut, "v20"},
		version{30, KindPut, "v30"},
	)
	runGC(t, s, 25)

	err := s.ViewAt(0, func(x *kv.Txn) error {
		_, _, err := Get(x, 1, key, 15)
		return err
	})
	if !errors.Is(err, ErrSnapshotTooOld) {
		t.Errorf("read at 15 below safe point 25 returned %v, want ErrSnapshotTooOld", err)
	}
	// At and above the safe point, reads are unaffected.
	if got, _ := readAt(t, s, key, 25); got != "v20" {
		t.Errorf("read at the safe point = %q, want v20", got)
	}
}

// The safe point never moves backwards. A second GC at a lower point
// must not un-refuse reads that a higher one already made unsafe.
func TestTheSafePointIsMonotonic(t *testing.T) {
	key := []byte("k")
	s := historyOf(t, key, version{10, KindPut, "v10"}, version{20, KindPut, "v20"})
	runGC(t, s, 25)
	runGC(t, s, 15)
	var got uint64
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		var err error
		got, err = SafePoint(x, 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got != 25 {
		t.Errorf("safe point is %d after GC at 25 then 15, want 25", got)
	}
}
