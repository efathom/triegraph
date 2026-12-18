package kv

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// A single node's COMMIT has no raft log behind it: it is not answered
// until the store's log is synced, and a failed sync is never a success.
// Other writes are not synced one by one.
func TestACommitIsSyncedBeforeItIsAnswered(t *testing.T) {
	for _, managed := range []bool{false, true} {
		s, err := Open(Options{Dir: t.TempDir(), Managed: managed})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		syncs, fail := 0, error(nil)
		real := s.syncLog
		s.syncLog = func() error {
			syncs++
			return errors.Join(fail, real())
		}
		x, start, err := s.BeginTxn()
		if err != nil {
			t.Fatal(err)
		}
		x.Discard()
		op := func(k string) []Op { return []Op{{Key: []byte(k), Val: []byte("v")}} }
		if _, err := s.CommitTxn(start, op("a"), nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		if syncs != 1 {
			t.Errorf("managed=%v: the commit synced %d times, want 1", managed, syncs)
		}
		fail = errors.New("disk gone")
		if _, err := s.CommitTxn(start, op("b"), nil, nil, nil); !errors.Is(err, fail) {
			t.Errorf("managed=%v: a commit whose sync failed returned %v", managed, err)
		}
		if err := s.UpdateAuto(func(x *Txn) error { return x.Set([]byte("c"), nil) }); err != nil {
			t.Fatal(err)
		}
		if syncs != 2 {
			t.Errorf("managed=%v: %d syncs after a write that is not a commit, want 2", managed, syncs)
		}
	}
}

// Badger syncs only its active memtable's log, and any write can fill that
// memtable and seal it. The commit, and the writes it depends on (the id of
// a vertex it creates, the name of its label), are on disk all the same:
// the log they are in is synced by name.
func TestACommitSyncsTheLogsThatWereSealed(t *testing.T) {
	for _, c := range []struct {
		name         string
		beforeCommit bool // or else between the commit and its sync
	}{{"a write the commit depends on", true}, {"the commit", false}} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := Open(Options{Dir: dir, Managed: true, ValueThreshold: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			active := func() string {
				logs, err := filepath.Glob(filepath.Join(dir, "*.mem"))
				if err != nil || len(logs) == 0 {
					t.Fatalf("no logs: %v", err)
				}
				return slices.Max(logs)
			}
			// seal fills the active memtable with writes nobody syncs.
			seal := func() {
				val := make([]byte, 512<<10)
				_, _ = rand.Read(val)
				for i, was := 0, active(); active() == was; i++ {
					if err := s.SetAuto(fmt.Appendf(nil, "filler-%d", i), val); err != nil {
						t.Fatal(err)
					}
				}
			}
			var synced []string
			real := s.syncFile
			s.syncFile = func(path string) error {
				synced = append(synced, path)
				return real(path)
			}
			x, start, err := s.BeginTxn()
			if err != nil {
				t.Fatal(err)
			}
			x.Discard()
			if err := s.SetAuto([]byte("name"), []byte("v")); err != nil {
				t.Fatal(err)
			}
			log := active()
			if c.beforeCommit {
				seal()
			} else {
				s.syncLog = func() error { seal(); return nil }
			}
			op := []Op{{Key: []byte("row"), Val: []byte("v")}}
			if _, err := s.CommitTxn(start, op, nil, nil, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(log); !slices.Contains(synced, log) && err == nil { // gone is flushed
				t.Errorf("%s was sealed with the write in it and only %v were synced", log, synced)
			}
			// Never written again, so not synced again.
			before := len(synced)
			s.syncLog = func() error { return nil }
			if _, err := s.CommitTxn(s.LastCommit(), op, nil, nil, nil); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(synced[before:], log) {
				t.Errorf("%s was synced twice", log)
			}
		})
	}
}

// A sync that arrives once the store is closed -- a background pass that
// outlived its node -- is refused with an error, not a nil dereference
// inside Badger.
func TestSyncAfterCloseIsAnError(t *testing.T) {
	st, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sync after Close = %v, want ErrClosed", err)
	}
}

// The other calls a background pass makes -- dropping a retired
// partition's rows, collecting the value log -- are refused on a closed
// store too.
func TestDropAndValueLogGCAfterCloseAreErrors(t *testing.T) {
	st, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.DropPrefix(PartitionPrefix(1)); !errors.Is(err, ErrClosed) {
		t.Errorf("DropPrefix after Close = %v, want ErrClosed", err)
	}
	if err := st.RunValueLogGC(); !errors.Is(err, ErrClosed) {
		t.Errorf("RunValueLogGC after Close = %v, want ErrClosed", err)
	}
}
