// Package hlc is the hybrid-logical timestamp layout (spec §7.2): physical
// milliseconds in the high bits, a logical counter in the low LogicalBits.
//
// It is a leaf with no dependencies, and that is the point. Two packages
// need to agree on this layout and neither may import the other: internal/pd
// issues the timestamps, and internal/txn reads the physical component back
// out to decide whether a lock has outlived its TTL. internal/txn
// deliberately imports no other cluster package, so before this existed it
// carried the shift as a bare literal with a comment naming the constant it
// was copying — two definitions with nothing to keep them equal.
//
// The failure mode that costs is silent. Change LogicalBits in one place and
// every lock either looks instantly expired (resolvers roll back live
// transactions) or never expires (a dead coordinator blocks a key forever).
// Neither reports an error. A test-only version of exactly this — a fake TSO
// that shifted by 18 while the code under test did not — is on record as one
// of the four bugs the M2-5 harness found.
package hlc

// LogicalBits is how many low bits of a timestamp hold the logical counter.
const LogicalBits = 18

// MaxLogical is the largest logical counter, so one millisecond holds
// MaxLogical+1 = 262144 distinct timestamps.
const MaxLogical = 1<<LogicalBits - 1

// Encode packs a physical millisecond and a logical counter into one
// timestamp. The counter is masked rather than checked: a caller that
// overflows it has already lost ordering, and the mask keeps the physical
// component intact so the damage stays inside one millisecond.
func Encode(physical int64, logical uint32) uint64 {
	return uint64(physical)<<LogicalBits | uint64(logical&MaxLogical)
}

// Physical is the wall-clock millisecond a timestamp was issued in.
func Physical(ts uint64) int64 { return int64(ts >> LogicalBits) }

// Logical is the within-millisecond counter.
func Logical(ts uint64) uint32 { return uint32(ts & MaxLogical) }
