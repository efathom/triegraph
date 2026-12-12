package pd

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkTso is one timestamp at a time through a client of a three-node
// PD, from one caller and from 64 at once.
func BenchmarkTso(b *testing.B) {
	for _, c := range []struct {
		name    string
		callers int
	}{{"serial", 1}, {"64callers", 64}} {
		b.Run(c.name, func(b *testing.B) {
			nodes := threePD(b)
			waitFor(b, "PD leader", func() bool { return leaderOf(nodes) != 0 })
			cl, err := NewClient(nodes[1].cfg.Peers, ClientOptions{})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = cl.Close() }()
			ctx := context.Background()
			waitFor(b, "a first timestamp", func() bool { _, err := cl.Timestamp(ctx); return err == nil })

			var left atomic.Int64
			left.Store(int64(b.N))
			var spent atomic.Int64
			var wg sync.WaitGroup
			b.ResetTimer()
			for range c.callers {
				wg.Go(func() {
					for left.Add(-1) >= 0 {
						t0 := time.Now()
						if _, err := cl.Timestamp(ctx); err != nil {
							b.Error(err)
							return
						}
						spent.Add(int64(time.Since(t0)))
					}
				})
			}
			wg.Wait()
			b.ReportMetric(float64(spent.Load())/float64(b.N), "ns/request")
		})
	}
}
