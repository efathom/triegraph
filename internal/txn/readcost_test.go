package txn

import (
	"fmt"
	"testing"

	"triegraph/internal/kv"
)

// BenchmarkReadCost is the arithmetic behind the storage decision: what
// does a snapshot read cost against what a direct read costs, per row?
//
// It matters because an adjacency cursor walks millions of rows. A point
// read's overhead is invisible; the same overhead inside a traversal is
// the whole cost of the traversal.
//
// `versions` is how many committed versions a key has accumulated. It is
// the parameter that decides the answer: a snapshot read walks write
// records newest-first until it finds one at or below its read timestamp,
// so a hot key rewritten many times costs more to read than a cold one,
// and with no MVCC garbage collection that number only grows.
func BenchmarkReadCost(b *testing.B) {
	for _, versions := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("direct_%d_versions", versions), func(b *testing.B) {
			s := openStore(b)
			key := []byte("k")
			if err := s.Update(func(x *kv.Txn) error {
				return x.Set(kv.VertexPropKey(1, 7, 1), []byte("v"))
			}); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := s.ViewAt(0, func(x *kv.Txn) error {
					_, err := x.Get(kv.VertexPropKey(1, 7, 1))
					return err
				}); err != nil {
					b.Fatal(err)
				}
			}
			_ = key
		})

		b.Run(fmt.Sprintf("snapshot_%d_versions", versions), func(b *testing.B) {
			s := openStore(b)
			key := []byte("k")
			// Lay down `versions` committed versions of one key.
			for v := 1; v <= versions; v++ {
				ts := uint64(v * 2)
				if err := s.Update(func(x *kv.Txn) error {
					if err := x.Set(kv.DataKey(1, key, ts), []byte("v")); err != nil {
						return err
					}
					return x.Set(kv.WriteKey(1, key, ts+1),
						WriteRecord{Kind: KindPut, StartTS: ts}.Encode())
				}); err != nil {
					b.Fatal(err)
				}
			}
			readTS := uint64(versions*2 + 1)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := s.ViewAt(0, func(x *kv.Txn) error {
					_, _, err := Get(x, 1, key, readTS)
					return err
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func openStore(b *testing.B) *kv.Store {
	b.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = s.Close() })
	return s
}
