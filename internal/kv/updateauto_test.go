package kv

import (
	"sync"
	"testing"
)

// Concurrent UpdateAuto calls on a managed store must not hand out the
// same vertex id twice. Unmanaged, Badger's conflict check fails one of
// two transactions that both read and wrote the counter; managed, the
// write is blind, and only UpdateAuto's own serialisation stands between
// two loader goroutines and a shared vid.
func TestUpdateAutoOnManagedAllocatesDistinctVIDs(t *testing.T) {
	for _, managed := range []bool{false, true} {
		s, err := Open(Options{InMemory: true, Managed: managed})
		if err != nil {
			t.Fatal(err)
		}
		const workers, each = 8, 50
		var mu sync.Mutex
		seen := map[uint64]int{}
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < each; i++ {
					var vid uint64
					for {
						err := s.UpdateAuto(func(x *Txn) error {
							var err error
							vid, err = x.NextVertexID(1)
							return err
						})
						if err == nil {
							break
						}
						if err != ErrConflict {
							t.Error(err)
							return
						}
					}
					mu.Lock()
					seen[vid]++
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		for vid, n := range seen {
			if n != 1 {
				t.Errorf("managed=%v: vid %d allocated %d times", managed, vid, n)
			}
		}
		if len(seen) != workers*each {
			t.Errorf("managed=%v: %d distinct vids, want %d", managed, len(seen), workers*each)
		}
		_ = s.Close()
	}
}
