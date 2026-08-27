package pd

import (
	"errors"
	"testing"

	"triegraph/internal/kv"
)

func dirRanges(parts map[uint32]kv.VIDRange) *Directory {
	d := NewDirectory()
	for pid, r := range parts {
		d.Partitions[pid] = PartitionMeta{ID: pid, Voters: []uint64{1}, ConfVer: 1, Range: r}
	}
	return d
}

func TestRouteFindsTheOwningPartition(t *testing.T) {
	d := dirRanges(map[uint32]kv.VIDRange{
		1: {Lo: 0, Hi: 100},
		2: {Lo: 100, Hi: ^uint64(0)},
	})
	for _, c := range []struct {
		vid  uint64
		want uint32
	}{{0, 1}, {99, 1}, {100, 2}, {1 << 40, 2}} {
		got, err := d.Route(c.vid)
		if err != nil {
			t.Fatalf("Route(%d): %v", c.vid, err)
		}
		if got.ID != c.want {
			t.Errorf("Route(%d) = partition %d, want %d", c.vid, got.ID, c.want)
		}
	}
}

// A vertex with no home must be an error, not an arbitrary partition.
func TestRouteFailsOnAGap(t *testing.T) {
	d := dirRanges(map[uint32]kv.VIDRange{1: {Lo: 0, Hi: 100}})
	if _, err := d.Route(500); !errors.Is(err, ErrNoRoute) {
		t.Errorf("Route into a gap = %v, want ErrNoRoute", err)
	}
}

func TestCoverageCatchesOverlapAndGaps(t *testing.T) {
	full := dirRanges(map[uint32]kv.VIDRange{
		1: {Lo: 0, Hi: 100},
		2: {Lo: 100, Hi: ^uint64(0)},
	})
	if err := full.Coverage(); err != nil {
		t.Errorf("a complete cover was rejected: %v", err)
	}
	overlap := dirRanges(map[uint32]kv.VIDRange{
		1: {Lo: 0, Hi: 200},
		2: {Lo: 100, Hi: ^uint64(0)},
	})
	if err := overlap.Coverage(); !errors.Is(err, ErrRangeOverlap) {
		t.Errorf("overlap = %v, want ErrRangeOverlap", err)
	}
	gap := dirRanges(map[uint32]kv.VIDRange{
		1: {Lo: 0, Hi: 100},
		2: {Lo: 200, Hi: ^uint64(0)},
	})
	if err := gap.Coverage(); !errors.Is(err, ErrRangeGap) {
		t.Errorf("gap = %v, want ErrRangeGap", err)
	}
}

// Ids are never reused, across restarts included.
func TestPartitionIDsAreNeverReused(t *testing.T) {
	s := NewState()
	apply := func(b []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(s.AppliedIndex()+1, b); err != nil {
			t.Fatal(err)
		}
	}
	apply(EncodePutPartition(PartitionMeta{ID: 1, Voters: []uint64{1}, Range: kv.FullRange()}))
	apply(EncodeAllocPartitionID(2))
	apply(EncodeAllocPartitionID(3))

	if got := s.NextPartitionID(); got <= 3 {
		t.Errorf("NextPartitionID = %d; ids must never be reused", got)
	}
	_, data, err := s.SnapshotAt()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewState()
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	if restored.NextPartitionID() != s.NextPartitionID() {
		t.Errorf("after restore NextPartitionID = %d, want %d",
			restored.NextPartitionID(), s.NextPartitionID())
	}
}

// Bootstrap must give the first partition the whole keyspace.
func TestBootstrapCoversTheKeyspace(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := pdTestCtx(t)
	defer cancel()

	if _, err := srv.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	d := n.State().Directory()
	if err := d.Coverage(); err != nil {
		t.Fatalf("a freshly bootstrapped directory does not cover the keyspace: %v", err)
	}
	if _, err := d.Route(12345); err != nil {
		t.Errorf("Route after bootstrap: %v", err)
	}
}
