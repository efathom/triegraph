package txn

import (
	"bytes"
	"testing"
)

func TestLockRoundTrips(t *testing.T) {
	in := Lock{
		Primary:   []byte("the-primary-key"),
		StartTS:   1 << 40,
		Kind:      KindPut,
		TTLMillis: 3000,
	}
	out, err := DecodeLock(in.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Primary, in.Primary) || out.StartTS != in.StartTS ||
		out.Kind != in.Kind || out.TTLMillis != in.TTLMillis {
		t.Errorf("lock round-tripped to %+v, want %+v", out, in)
	}
}

// A lock must always name its primary. Without it a reader that meets the
// lock has nowhere to ask whether the transaction committed.
func TestLockWithoutAPrimaryIsRejected(t *testing.T) {
	l := Lock{StartTS: 5, Kind: KindPut}
	if _, err := DecodeLock(l.Encode()); err == nil {
		t.Error("a lock with no primary was accepted")
	}
}

func TestIsPrimary(t *testing.T) {
	key := []byte("k")
	l := Lock{Primary: key, StartTS: 1, Kind: KindPut}
	if !l.IsPrimary(key) {
		t.Error("a lock pointing at its own key is not reported primary")
	}
	if l.IsPrimary([]byte("other")) {
		t.Error("a lock was reported primary for a different key")
	}
}

// TTL is measured from StartTS's physical component, so a clock that never
// advances cannot keep a dead transaction alive.
func TestLockExpiry(t *testing.T) {
	l := Lock{Primary: []byte("k"), StartTS: 1000 << 18, Kind: KindPut, TTLMillis: 3000}
	if l.Expired(3_999) {
		t.Error("a lock expired before its TTL elapsed")
	}
	if !l.Expired(4_001) {
		t.Error("a lock did not expire after its TTL elapsed")
	}
}

// A zero TTL must not mean "expired immediately" — that would let any reader
// roll back a transaction the instant it prewrote.
func TestZeroTTLNeverExpires(t *testing.T) {
	l := Lock{Primary: []byte("k"), StartTS: 1000 << 18, Kind: KindPut}
	if l.Expired(^uint64(0)) {
		t.Error("a lock with no TTL expired; a reader could roll back a live transaction")
	}
}

func TestWriteRecordRoundTrips(t *testing.T) {
	for _, k := range []Kind{KindPut, KindDelete, KindRollback} {
		in := WriteRecord{StartTS: 12345, Kind: k}
		out, err := DecodeWriteRecord(in.Encode())
		if err != nil {
			t.Fatal(err)
		}
		if out != in {
			t.Errorf("write record round-tripped to %+v, want %+v", out, in)
		}
	}
}

// A rollback record must be distinguishable from a commit.
func TestRollbackIsNotCommitted(t *testing.T) {
	if (WriteRecord{StartTS: 1, Kind: KindRollback}).Committed() {
		t.Error("a rollback record reports as committed")
	}
	for _, k := range []Kind{KindPut, KindDelete} {
		if !(WriteRecord{StartTS: 1, Kind: k}).Committed() {
			t.Errorf("a %v record does not report as committed", k)
		}
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for _, b := range [][]byte{nil, {}, {1, 2, 3}} {
		if _, err := DecodeLock(b); err == nil {
			t.Errorf("DecodeLock accepted %d bytes", len(b))
		}
		if _, err := DecodeWriteRecord(b); err == nil {
			t.Errorf("DecodeWriteRecord accepted %d bytes", len(b))
		}
	}
}
