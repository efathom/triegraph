package server

import (
	"context"
	"math"
	"testing"
)

// PageRank scores are a probability distribution: they must sum to 1.
// The algorithm package asserts this directly; this asserts it through
// the CALL surface, which is the path a client actually takes.
func TestPageRankThroughCallSumsToOne(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dangles bool
	}{
		{"every vertex has an out-edge", false},
		{"some vertices dangle", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := Open(Options{InMemory: true, PID: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = n.Close() }()

			if err := n.Seed(func(w Writer) error {
				a, err := w.Vertex("V", map[string]any{"n": int64(1)})
				if err != nil {
					return err
				}
				b, err := w.Vertex("V", map[string]any{"n": int64(2)})
				if err != nil {
					return err
				}
				c, err := w.Vertex("V", map[string]any{"n": int64(3)})
				if err != nil {
					return err
				}
				if err := w.Edge(a, "E", b); err != nil {
					return err
				}
				if err := w.Edge(b, "E", c); err != nil {
					return err
				}
				if tc.dangles {
					return nil // c has no out-edge
				}
				return w.Edge(c, "E", a)
			}); err != nil {
				t.Fatal(err)
			}
			if err := n.RebuildSnapshot(context.Background()); err != nil {
				t.Fatal(err)
			}

			res, err := n.Run(context.Background(),
				"CALL triegraph.pagerank.global({}) YIELD vid, score RETURN vid, score", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Close()
			var sum float64
			rows := 0
			for res.Next() {
				s, ok := res.Row()[1].(float64)
				if !ok {
					t.Fatalf("score is %T, not a float64", res.Row()[1])
				}
				sum += s
				rows++
			}
			if err := res.Err(); err != nil {
				t.Fatal(err)
			}
			if rows != 3 {
				t.Errorf("%d scores, want 3", rows)
			}
			// The residual is bounded by the tolerance, not by the
			// tolerance times the vertex count -- that scaling is what
			// algo.PageRank.scaledTolerance exists for.
			if math.Abs(sum-1) > 1e-4 {
				t.Errorf("scores sum to %.9f, want 1 (lost %.6f)", sum, 1-sum)
			}
		})
	}
}
