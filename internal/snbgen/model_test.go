package snbgen

import (
	"math/rand/v2"
	"sort"
	"testing"
)

// Dimension tables are fixed in LDBC: a bigger network has more people in
// the same set of cities. Scaling them would also destroy the rarity that
// makes the planner's rarest-label anchoring observable.
func TestDimensionTablesDoNotScale(t *testing.T) {
	one, ten := counts(1), counts(10)
	for _, k := range []Kind{Place, Tag, TagClass, Organisation} {
		if one.Of(k) != ten.Of(k) {
			t.Errorf("%v scaled: %d at SF1, %d at SF10", k, one.Of(k), ten.Of(k))
		}
	}
	for _, k := range []Kind{Person, Forum, Post, Comment} {
		if got, want := ten.Of(k), one.Of(k)*10; got != want {
			t.Errorf("%v at SF10 = %d, want %d", k, got, want)
		}
	}
}

// A reply must be strictly newer than what it replies to, because the
// bench queries order on creationDate. parentMax encodes the margin that
// makes that true for every jittered date, so test the property it claims
// rather than one example of it.
func TestReplyIsAlwaysNewerThanItsParent(t *testing.T) {
	const nChild, nParent = 20000, 10000
	r := rand.New(rand.NewPCG(1, 2))
	checked := 0
	for c := int64(0); c < nChild; c++ {
		pMax := parentMax(c, nChild, nParent)
		if pMax < 0 {
			continue
		}
		p := r.Int64N(pMax + 1)
		child := creationDate(Comment, c, nChild, 7)
		parent := creationDate(Post, p, nParent, 7)
		if !child.After(parent) {
			t.Fatalf("comment %d (%s) not after post %d (%s)", c, child, p, parent)
		}
		checked++
	}
	if checked < nChild/2 {
		t.Fatalf("only %d of %d children had a parent; the margin is too wide", checked, nChild)
	}
}

// Dates must be jittered off the exact slot order, or ORDER BY
// creationDate DESC becomes "take the highest ids".
func TestDatesAreNotExactlyIDOrdered(t *testing.T) {
	const n = 1000
	inversions := 0
	for i := int64(1); i < n; i++ {
		if creationDate(Post, i, n, 7).Before(creationDate(Post, i-1, n, 7)) {
			inversions++
		}
	}
	if inversions == 0 {
		t.Error("dates are exactly id-ordered; the jitter is not doing anything")
	}
}

// Skew is the point: uniform degrees make every cursor cost the same and
// hide the behaviour NFR-4 exists to expose.
func TestPowerLawIsSkewedAndHitsItsMean(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	const n = 100000
	sum, deg := 0, make([]int, 0, n)
	for i := 0; i < n; i++ {
		d := powerLaw(r, 16)
		sum += d
		deg = append(deg, d)
	}
	mean := float64(sum) / n
	if mean < 14 || mean > 18 {
		t.Errorf("mean degree %.2f, want ~16", mean)
	}
	sort.Ints(deg)
	p50, p99 := deg[n/2], deg[n*99/100]
	if p50 < 1 {
		p50 = 1
	}
	if float64(p99)/float64(p50) < 4 {
		t.Errorf("p99/p50 = %d/%d, want a ratio above 4", p99, p50)
	}
}

// The dataset must be reproducible across processes, so the mixer cannot
// be maphash: its seed is randomised per process.
func TestHashIsStableAcrossProcesses(t *testing.T) {
	if got := hash64(42, 3, 7); got != hash64(42, 3, 7) {
		t.Fatal("hash64 is not deterministic within a process")
	}
	// A literal pinned from the splitmix64 definition. A mixer seeded per
	// process would still pass the check above and fail this one, rather
	// than silently making every recorded measurement unrepeatable.
	const want = 0x29d6d8df31f34082
	if got := hash64(42, 3, 7); got != want {
		t.Errorf("hash64(42,3,7) = %#016x, want %#016x", got, want)
	}
}
