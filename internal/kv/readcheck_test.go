package kv

import "testing"

// A recorded read is a claim about the store, and CheckReads is how a
// replica tests the claim against its own state before applying the
// effects that were decided from it.
func TestCheckReadsSeesPointAndRangeChanges(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	k := func(i byte) []byte { return VertexStubKey(1, uint64(i)) }
	if err := s.ApplyOps([]Op{{Key: k(1), Val: []byte("a")}, {Key: k(3), Val: []byte("c")}}); err != nil {
		t.Fatal(err)
	}

	// The closure: reads 1 (present), 2 (absent), and scans the whole
	// stub prefix; writes nothing that matters here.
	_, reads, err := s.SimulateReads(func(x *Txn) error {
		if _, err := x.Get(k(1)); err != nil {
			return err
		}
		if _, err := x.Get(k(2)); err != ErrNotFound {
			return err
		}
		return x.ScanPrefix(PartitionTagPrefix(1, TagVertexStub), func(_, _ []byte) error { return nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(reads) != 3 {
		t.Fatalf("recorded %d reads, want 3 (two point, one range): %+v", len(reads), reads)
	}
	check := func(want bool, why string) {
		t.Helper()
		ok, err := s.CheckReads(reads)
		if err != nil {
			t.Fatal(err)
		}
		if ok != want {
			t.Errorf("CheckReads = %v, want %v: %s", ok, want, why)
		}
	}
	check(true, "nothing changed")

	// Point: the value read has changed.
	if err := s.ApplyOps([]Op{{Key: k(1), Val: []byte("A")}}); err != nil {
		t.Fatal(err)
	}
	check(false, "key 1's value changed under the read")
	_ = s.ApplyOps([]Op{{Key: k(1), Val: []byte("a")}})
	check(true, "restored")

	// Point: an absent key appeared.
	_ = s.ApplyOps([]Op{{Key: k(2), Val: []byte("b")}})
	check(false, "key 2 appeared under an absent read (and inside the scan)")
	_ = s.ApplyOps([]Op{{Key: k(2), Delete: true}})
	check(true, "restored")

	// Range: a key appeared inside the scanned window that no point read
	// covers -- the phantom.
	_ = s.ApplyOps([]Op{{Key: k(9), Val: []byte("z")}})
	check(false, "key 9 appeared inside the scanned prefix")
	_ = s.ApplyOps([]Op{{Key: k(9), Delete: true}})
	check(true, "restored")

	// A scan the closure stopped early is checked only as far as it went.
	_, reads, err = s.SimulateReads(func(x *Txn) error {
		n := 0
		err := x.ScanPrefix(PartitionTagPrefix(1, TagVertexStub), func(_, _ []byte) error {
			n++
			if n == 1 {
				return errStop
			}
			return nil
		})
		if err == errStop {
			err = nil // the sentinel is how a closure stops a scan early
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.ApplyOps([]Op{{Key: k(9), Val: []byte("z")}})
	check(true, "key 9 is past where the scan stopped")
	_ = s.ApplyOps([]Op{{Key: k(0), Val: []byte("0")}})
	check(false, "key 0 sorts before where the scan stopped")
}

var errStop = &stopError{}

type stopError struct{}

func (*stopError) Error() string { return "stop" }

// A scan over the EMPTY prefix -- the whole store -- must survive the
// copy in Reads and the wire as a range read. Prefix has no bytes to be
// non-nil, so the flag is what carries it; checked as a point read of
// the empty key, Badger refuses and the refusal stops the group.
func TestAScanOverTheEmptyPrefixIsStillARangeRead(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.ApplyOps([]Op{{Key: VertexStubKey(1, 1), Val: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	_, reads, err := s.SimulateReads(func(x *Txn) error {
		return x.ScanPrefix(nil, func(_, _ []byte) error { return nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(reads) != 1 || !reads[0].IsRange() {
		t.Fatalf("reads = %+v, want one range read", reads)
	}
	ok, err := s.CheckReads(reads)
	if err != nil || !ok {
		t.Fatalf("CheckReads = %v, %v; want true, nil", ok, err)
	}
	_ = s.ApplyOps([]Op{{Key: VertexStubKey(1, 2), Val: []byte("b")}})
	if ok, err := s.CheckReads(reads); err != nil || ok {
		t.Fatalf("after an insert anywhere CheckReads = %v, %v; want false, nil", ok, err)
	}
}
