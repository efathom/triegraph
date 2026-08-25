package kv

import (
	"bytes"
	"math"
	"math/rand"
	"sort"
	"testing"
)

func TestAdjKeyRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 10000; i++ {
		pid := r.Uint32()
		src, dst, seq := r.Uint64(), r.Uint64(), r.Uint64()
		etype := uint16(r.Intn(1 << 16))

		k := AdjOutKey(pid, src, etype, dst, seq)
		gpid, gtag, gsrc, getype, gdst, gseq := ParseAdjKey(k)
		if gpid != pid || gtag != TagAdjOut || gsrc != src || getype != etype || gdst != dst || gseq != seq {
			t.Fatalf("out roundtrip mismatch")
		}

		ki := AdjInKey(pid, dst, etype, src, seq)
		gpid, gtag, gsrc, getype, gdst, gseq = ParseAdjKey(ki)
		if gpid != pid || gtag != TagAdjIn || gsrc != src || getype != etype || gdst != dst || gseq != seq {
			t.Fatalf("in roundtrip mismatch")
		}

		if !bytes.HasPrefix(k, AdjOutPrefix(pid, src, etype)) {
			t.Fatal("prefix mismatch")
		}
	}
}

// Property: encoded adjacency keys sort lexicographically in tuple order
// (src, etype, dst, seq) — the LTJ cursor contract.
func TestAdjKeyOrdering(t *testing.T) {
	type tup struct {
		src, seq, dst uint64
		etype         uint16
	}
	r := rand.New(rand.NewSource(2))
	tups := make([]tup, 2000)
	for i := range tups {
		tups[i] = tup{r.Uint64(), r.Uint64(), r.Uint64(), uint16(r.Intn(8))}
	}
	sort.Slice(tups, func(i, j int) bool {
		a, b := tups[i], tups[j]
		if a.src != b.src {
			return a.src < b.src
		}
		if a.etype != b.etype {
			return a.etype < b.etype
		}
		if a.dst != b.dst {
			return a.dst < b.dst
		}
		return a.seq < b.seq
	})
	prev := []byte(nil)
	for _, tp := range tups {
		k := AdjOutKey(7, tp.src, tp.etype, tp.dst, tp.seq)
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("ordering violated at %+v", tp)
		}
		prev = k
	}
}

func TestOrderableEncodings(t *testing.T) {
	r := rand.New(rand.NewSource(3))

	ints := make([]int64, 5000)
	for i := range ints {
		ints[i] = int64(r.Uint64())
	}
	sort.Slice(ints, func(i, j int) bool { return ints[i] < ints[j] })
	for i := 1; i < len(ints); i++ {
		if EncodeOrderableUint64(ints[i-1]) > EncodeOrderableUint64(ints[i]) {
			t.Fatal("int64 order encoding violated")
		}
	}

	floats := make([]float64, 5000)
	for i := range floats {
		f := math.Float64frombits(r.Uint64())
		if math.IsNaN(f) { // NaN excluded from the orderable domain
			f = 0
		}
		floats[i] = f
	}
	sort.Float64s(floats)
	for i := 1; i < len(floats); i++ {
		if EncodeOrderableFloat64(floats[i-1]) > EncodeOrderableFloat64(floats[i]) {
			t.Fatalf("float64 order encoding violated at %v vs %v", floats[i-1], floats[i])
		}
	}
}
