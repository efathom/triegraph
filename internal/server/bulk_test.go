package server

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// bulkPuts writes what n created vertices buffer -- a stub, a label row
// and a property per vertex, three tags interleaved -- into a buffer.
func bulkPuts(b *localBuffer, n int) {
	for i := 1; i <= n; i++ {
		vid := uint64(i)
		b.set(kv.VertexStubKey(1, vid), nil)
		b.set(kv.LabelIndexKey(1, 1, vid), nil)
		b.set(kv.VertexPropKey(1, vid, 1), []byte{1})
	}
}

// A transaction's buffer takes a bulk write in O(N log N): 160k created
// vertices' rows go in well inside a second. A sorted slice with a copy
// per insert took tens of seconds here.
func TestABulkWriteIntoTheBufferIsNotQuadratic(t *testing.T) {
	if testing.Short() {
		t.Skip("timing guard")
	}
	b := newLocalBuffer()
	start := time.Now()
	bulkPuts(b, 160_000)
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("160k buffered vertices took %v", d)
	}
	if got := len(b.Range(kv.PartitionTagPrefix(1, kv.TagVertexStub))); got != 160_000 {
		t.Fatalf("stubs in range = %d", got)
	}
}

func BenchmarkBufferBulkPuts(b *testing.B) {
	for i := 0; i < b.N; i++ {
		bulkPuts(newLocalBuffer(), 160_000)
	}
}

// BenchmarkUnwindCreate160k is the reviewer's end-to-end measurement:
// one statement creating 160k nodes in a managed transaction.
func BenchmarkUnwindCreate160k(b *testing.B) {
	ids := make([]any, 160_000)
	for i := range ids {
		ids[i] = int64(i)
	}
	for i := 0; i < b.N; i++ {
		n, err := Open(Options{InMemory: true, PID: 1, Managed: true})
		if err != nil {
			b.Fatal(err)
		}
		tx, err := n.BeginTx(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		res, err := tx.Run(context.Background(), "UNWIND $ids AS i CREATE (:B {k: i})", map[string]any{"ids": ids})
		if err != nil {
			b.Fatal(err)
		}
		for res.Next() {
		}
		if err := res.Err(); err != nil {
			b.Fatal(err)
		}
		_ = tx.Rollback(context.Background())
		_ = n.Close()
	}
}
