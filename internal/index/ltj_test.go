package index

import (
	"errors"
	"math/rand"
	"sort"
	"testing"
)

// bruteForceIntersect returns the sorted intersection of the given sorted
// unique slices.
func bruteForceIntersect(sets [][]uint64) []uint64 {
	if len(sets) == 0 {
		return nil
	}
	count := map[uint64]int{}
	for _, s := range sets {
		for _, v := range s {
			count[v]++
		}
	}
	var out []uint64
	for v, c := range count {
		if c == len(sets) {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func sortedUnique(r *rand.Rand, n, universe int) []uint64 {
	m := map[uint64]struct{}{}
	for len(m) < n {
		m[uint64(r.Intn(universe))] = struct{}{}
	}
	out := make([]uint64, 0, n)
	for v := range m {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Property: Intersect == brute-force set intersection, for random inputs.
func TestIntersectVsBruteForce(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	for trial := 0; trial < 2000; trial++ {
		k := 2 + r.Intn(4) // 2..5 relations
		sets := make([][]uint64, k)
		cs := make([]Cursor, k)
		for i := range sets {
			sets[i] = sortedUnique(r, r.Intn(120), 300)
			cs[i] = NewSliceCursor(sets[i])
		}
		want := bruteForceIntersect(sets)
		got := Collect(cs)
		if !equalU64(got, want) {
			t.Fatalf("trial %d: got %v, want %v (sets=%v)", trial, got, want, sets)
		}
	}
}

func TestIntersectEdgeCases(t *testing.T) {
	// empty anywhere -> empty
	if got := Collect([]Cursor{NewSliceCursor(nil), NewSliceCursor([]uint64{1})}); len(got) != 0 {
		t.Fatalf("expected empty, got %v", got)
	}
	// identical sets
	s := []uint64{1, 5, 9, 100}
	got := Collect([]Cursor{NewSliceCursor(s), NewSliceCursor(s), NewSliceCursor(s)})
	if !equalU64(got, s) {
		t.Fatalf("identical: got %v want %v", got, s)
	}
	// single cursor -> itself
	got = Collect([]Cursor{NewSliceCursor(s)})
	if !equalU64(got, s) {
		t.Fatalf("single: got %v want %v", got, s)
	}
	// zero cursors
	if got := Collect(nil); got != nil {
		t.Fatalf("nil: got %v", got)
	}
}

// Triangle query (a)-[]->(b)-[]->(c)-[]->(a) via LTJ vs brute force.
// A failing cursor must stop the intersection, not read as "no match": the
// yield must never run, so a storage error cannot come back as a short
// result set that looks successful.
func TestIntersectAbortsOnCursorError(t *testing.T) {
	fail := errors.New("storage is gone")
	cs := []Cursor{
		NewSliceCursor([]uint64{1, 2, 3}),
		NewErrCursor(fail),
	}
	var yielded []uint64
	Intersect(cs, func(k uint64) bool {
		yielded = append(yielded, k)
		return true
	})
	if len(yielded) != 0 {
		t.Fatalf("Intersect over a failing cursor yielded %v, want nothing", yielded)
	}
	if err := FirstErr(cs); !errors.Is(err, fail) {
		t.Fatalf("FirstErr = %v, want the cursor's error", err)
	}
}

// Triangle query (a)-[]->(b)-[]->(c)-[]->(a) via LTJ vs brute force.
func TestTriangleCountVsBruteForce(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	const n = 120
	out := make(map[uint64][]uint64)
	in := make(map[uint64][]uint64)
	for i := uint64(0); i < n; i++ {
		for j := uint64(0); j < n; j++ {
			if i != j && r.Float64() < 0.06 {
				out[i] = append(out[i], j)
				in[j] = append(in[j], i)
			}
		}
	}
	for _, xs := range out {
		sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] })
	}
	for _, xs := range in {
		sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] })
	}

	// Brute force.
	var want int
	for a := uint64(0); a < n; a++ {
		for _, b := range out[a] {
			for _, c := range out[b] {
				for _, x := range out[c] {
					if x == a {
						want++
					}
				}
			}
		}
	}

	// LTJ: VEO = [a, b, c]; for bound (a, b) intersect out(b) with in(a) = {c}.
	var got int
	for a := uint64(0); a < n; a++ {
		if len(out[a]) == 0 {
			continue
		}
		inA := in[a]
		if len(inA) == 0 {
			continue
		}
		for _, b := range out[a] {
			if len(out[b]) == 0 {
				continue
			}
			got += len(Collect([]Cursor{
				NewSliceCursor(out[b]),
				NewSliceCursor(inA),
			}))
		}
	}
	if got != want {
		t.Fatalf("triangles: LTJ=%d brute=%d", got, want)
	}
}

// Merge2 must equal the sorted union of its inputs (with dedup), and Seek
// must land on the first union element >= target.
func TestMerge2(t *testing.T) {
	r := rand.New(rand.NewSource(99))
	for trial := 0; trial < 500; trial++ {
		a := sortedUnique(r, r.Intn(100), 200)
		b := sortedUnique(r, r.Intn(100), 200)
		union := bruteForceUnion(a, b)

		m := NewMerge2(NewSliceCursor(a), NewSliceCursor(b))
		var got []uint64
		for !m.AtEnd() {
			got = append(got, m.Key())
			m.Next()
		}
		if !equalU64(got, union) {
			t.Fatalf("trial %d union: got %v want %v", trial, got, union)
		}

		// Seek property at random targets.
		for _, tgt := range []uint64{0, 57, 130, 199, 500} {
			m2 := NewMerge2(NewSliceCursor(a), NewSliceCursor(b))
			m2.Seek(tgt)
			i := sort.Search(len(union), func(i int) bool { return union[i] >= tgt })
			if i == len(union) {
				if !m2.AtEnd() {
					t.Fatalf("seek %d: expected AtEnd, got key %d", tgt, m2.Key())
				}
			} else if m2.AtEnd() || m2.Key() != union[i] {
				t.Fatalf("seek %d: got %v want %d", tgt, m2, union[i])
			}
		}
	}
}

func bruteForceUnion(a, b []uint64) []uint64 {
	m := map[uint64]struct{}{}
	for _, v := range a {
		m[v] = struct{}{}
	}
	for _, v := range b {
		m[v] = struct{}{}
	}
	out := make([]uint64, 0, len(m))
	for v := range m {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func equalU64(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
