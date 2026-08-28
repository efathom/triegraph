//go:build chaos

package chaos

import "testing"

// Account ids must spread across the vertex-id space, or every account
// lands in partition 1 and the workload never takes the 2PC path it exists
// to exercise.
func TestAccountIDsSpreadAcrossTheKeyspace(t *testing.T) {
	ids := AccountIDs(64)
	if len(ids) != 64 {
		t.Fatalf("got %d ids for 64 accounts", len(ids))
	}
	seen := map[uint64]bool{}
	for _, id := range ids {
		if seen[id] {
			t.Fatalf("duplicate account id %d", id)
		}
		seen[id] = true
	}
	// With two partitions the split is at 2^63; both halves must be used.
	const mid = uint64(1) << 63
	var lo, hi int
	for _, id := range ids {
		if id < mid {
			lo++
		} else {
			hi++
		}
	}
	if lo == 0 || hi == 0 {
		t.Errorf("all 64 accounts fell on one side of the midpoint (%d low, %d high); "+
			"transfers would never cross a partition", lo, hi)
	}
}

// Conservation is the invariant: a total that changed means a transaction
// applied partially, twice, or vanished.
func TestConservationDetectsAChangedTotal(t *testing.T) {
	if err := CheckConservation(map[uint64]int64{1: 500, 2: 500}, 1000); err != nil {
		t.Errorf("a conserved total was reported as a violation: %v", err)
	}
	if err := CheckConservation(map[uint64]int64{1: 500, 2: 501}, 1000); err == nil {
		t.Error("a total that gained 1 was accepted")
	}
	if err := CheckConservation(map[uint64]int64{1: 500, 2: 499}, 1000); err == nil {
		t.Error("a total that lost 1 was accepted")
	}
}

// An account that vanished is a violation even when the total still matches
// — its balance simply drops out of the sum, so conservation alone cannot
// see it.
func TestConservationRejectsAMissingAccount(t *testing.T) {
	if err := CheckConservationOf(map[uint64]int64{1: 1000}, 1000, 2); err == nil {
		t.Error("an account that disappeared was accepted because the total happened to match")
	}
	if err := CheckConservationOf(map[uint64]int64{1: 500, 2: 500}, 1000, 2); err != nil {
		t.Errorf("a complete, conserved set was rejected: %v", err)
	}
}
