package index

import "math/rand/v2"

// AliasTable implements Vose's alias method: O(1) weighted draws after
// O(n) build. Maintained per hub vertex (degree >= hub threshold) for
// weighted/PPR-biased neighbor sampling (spec §4.3, §10.2).
type AliasTable struct {
	n     int
	prob  []float64 // per-column acceptance probability
	alias []int     // per-column alias
}

// NewAliasTable builds a table over the given non-negative weights.
// Zero total weight degrades to uniform.
func NewAliasTable(weights []float64) *AliasTable {
	n := len(weights)
	t := &AliasTable{n: n, prob: make([]float64, n), alias: make([]int, n)}
	if n == 0 {
		return t
	}
	var sum float64
	for _, w := range weights {
		if w > 0 {
			sum += w
		}
	}
	if sum == 0 {
		for i := range t.prob {
			t.prob[i] = 1
			t.alias[i] = i
		}
		return t
	}
	scaled := make([]float64, n)
	small, large := make([]int, 0, n), make([]int, 0, n)
	for i, w := range weights {
		scaled[i] = w / sum * float64(n)
		if scaled[i] < 1 {
			small = append(small, i)
		} else {
			large = append(large, i)
		}
	}
	for len(small) > 0 && len(large) > 0 {
		s := small[len(small)-1]
		small = small[:len(small)-1]
		l := large[len(large)-1]
		large = large[:len(large)-1]
		t.prob[s] = scaled[s]
		t.alias[s] = l
		scaled[l] = scaled[l] + scaled[s] - 1
		if scaled[l] < 1 {
			small = append(small, l)
		} else {
			large = append(large, l)
		}
	}
	// Numerical leftovers land on exact 1 (roundoff guard).
	for _, i := range large {
		t.prob[i] = 1
	}
	for _, i := range small {
		t.prob[i] = 1
	}
	return t
}

// Draw returns an index in [0, n) sampled proportionally to the weights.
func (t *AliasTable) Draw(r *rand.Rand) int {
	if t.n == 0 {
		return -1
	}
	i := r.IntN(t.n)
	if r.Float64() < t.prob[i] {
		return i
	}
	return t.alias[i]
}
