package index

import (
	"math"
	"math/rand/v2"
	"testing"
)

// The alias table must reproduce the target distribution (total variation
// distance below a loose bound) and handle degenerate inputs.
func TestAliasTableDistribution(t *testing.T) {
	weights := []float64{1, 2, 3, 4, 10, 0.5, 0.25}
	var sum float64
	for _, w := range weights {
		sum += w
	}
	tab := NewAliasTable(weights)
	r := rand.New(rand.NewPCG(1, 2))
	const draws = 400_000
	counts := make([]int, len(weights))
	for i := 0; i < draws; i++ {
		counts[tab.Draw(r)]++
	}
	var tvd float64
	for i, w := range weights {
		got := float64(counts[i]) / draws
		want := w / sum
		tvd += math.Abs(got-want) / 2
	}
	if tvd > 0.01 {
		t.Fatalf("TVD %f too large (counts %v)", tvd, counts)
	}
}

func TestAliasTableDegenerate(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))

	if got := NewAliasTable(nil).Draw(r); got != -1 {
		t.Fatalf("empty: got %d", got)
	}
	single := NewAliasTable([]float64{7})
	for i := 0; i < 100; i++ {
		if got := single.Draw(r); got != 0 {
			t.Fatalf("single: got %d", got)
		}
	}
	zeros := NewAliasTable([]float64{0, 0, 0})
	for i := 0; i < 100; i++ {
		if got := zeros.Draw(r); got < 0 || got >= 3 {
			t.Fatalf("zeros: got %d", got)
		}
	}
}
