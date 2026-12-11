package kv

import (
	"errors"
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
