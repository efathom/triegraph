// Package txn implements snapshot-isolated transactions with Percolator-style
// two-phase commit for cross-partition writes (spec §7.3).
//
// The isolation level is snapshot isolation, deliberately and not by
// omission: write skew is possible (ADR-5) and is demonstrated by the
// harness in skew_test.go. Anything worse — dirty reads, lost updates,
// non-repeatable reads — is not.
package txn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"triegraph/internal/hlc"
	"triegraph/internal/kv"
)

// ErrCorruptRecord means a stored record does not decode. It is never
// recoverable in place: a record this build cannot read is a record written
// by something else.
var ErrCorruptRecord = errors.New("txn: corrupt record")

// Kind distinguishes what a record represents.
type Kind uint8

const (
	KindPut Kind = iota + 1
	KindDelete
	// KindRollback marks a transaction that will never commit. It is a
	// RECORD, not an absence: without it, "no write record" is ambiguous
	// between "not decided yet" and "decided to abort", and a reader cannot
	// tell a live transaction from a dead one.
	KindRollback
)

func (k Kind) String() string {
	switch k {
	case KindPut:
		return "put"
	case KindDelete:
		return "delete"
	case KindRollback:
		return "rollback"
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

func (k Kind) valid() bool { return k >= KindPut && k <= KindRollback }

// Lock is the in-doubt marker on a key.
//
// Layout: | start_ts:8 | ttl_ms:8 | kind:1 | primary_len:2 | primary |
// followed, for a DIRECT lock only, by
// | 0x01 | value_len:4 | value | n:2 | n x ( key_len:2 | key | delta:8 ) |,
// and, when it carries rows, | 0x02 | n:2 | n x ( key_len:2 | key |
// val_len:4 | val ) |.
// A Percolator lock keeps the old bytes exactly, so every lock written
// before the trailer existed decodes as Direct=false.
type Lock struct {
	// Primary is the key holding this transaction's decision. EVERY lock a
	// transaction stages points at the same one; a reader that meets a lock
	// asks the primary rather than guessing. That pointer is why
	// coordinators need no durable state.
	Primary []byte
	StartTS uint64
	Kind    Kind
	// TTLMillis bounds how long a crashed coordinator can block others.
	// Only the PRIMARY's TTL is ever consulted: the decision lives there,
	// and a secondary whose primary is alive must wait however long that
	// takes. 0 means no expiry.
	TTLMillis uint64
	// Direct marks a lock staged by DirectPrewrite: its key is a row of the
	// direct keyspace, and the operation itself (Kind, and Value for a put)
	// rides in the lock, because the direct keyspace has nowhere to stage a
	// value that readers would not see.
	Direct bool
	// Value is a direct put's staged value. Empty for a delete, and always
	// for a Percolator lock, whose value is staged under DataKey.
	Value []byte
	// Counters are the partition's statistics deltas. Exactly one direct
	// lock per partition carries them, so whichever commit removes that lock
	// — the coordinator's, or a resolver rolling it forward — applies them,
	// and nothing else can apply them again.
	Counters []CounterDelta
	// Carried are rows the commit of this lock writes blind, unlocked and
	// unchecked: the catalog names the partition's rows may use. They ride
	// with the counters, on the same one lock.
	Carried []kv.Op
}

// directLockTag opens the direct-lock trailer. A byte rather than nothing
// so a future trailer can be told apart instead of misread as this one.
const directLockTag = 0x01

// carriedTag opens the carried rows' trailer, after the counters. Absent
// when there are none, so a lock written before it existed reads the same.
const carriedTag = 0x02

func (l Lock) Encode() []byte {
	n := 19 + len(l.Primary)
	if l.Direct {
		n += 5 + len(l.Value) + 2
		for _, c := range l.Counters {
			n += 2 + len(c.Key) + 8
		}
		if len(l.Carried) > 0 {
			n += 3
			for _, r := range l.Carried {
				n += 6 + len(r.Key) + len(r.Val)
			}
		}
	}
	b := make([]byte, 0, n)
	b = binary.BigEndian.AppendUint64(b, l.StartTS)
	b = binary.BigEndian.AppendUint64(b, l.TTLMillis)
	b = append(b, byte(l.Kind))
	b = binary.BigEndian.AppendUint16(b, uint16(len(l.Primary)))
	b = append(b, l.Primary...)
	if l.Direct {
		b = append(b, directLockTag)
		b = binary.BigEndian.AppendUint32(b, uint32(len(l.Value)))
		b = append(b, l.Value...)
		b = binary.BigEndian.AppendUint16(b, uint16(len(l.Counters)))
		for _, c := range l.Counters {
			b = binary.BigEndian.AppendUint16(b, uint16(len(c.Key)))
			b = append(b, c.Key...)
			b = binary.BigEndian.AppendUint64(b, uint64(c.Delta))
		}
		if len(l.Carried) > 0 {
			b = append(b, carriedTag)
			b = binary.BigEndian.AppendUint16(b, uint16(len(l.Carried)))
			for _, r := range l.Carried {
				b = binary.BigEndian.AppendUint16(b, uint16(len(r.Key)))
				b = append(b, r.Key...)
				b = binary.BigEndian.AppendUint32(b, uint32(len(r.Val)))
				b = append(b, r.Val...)
			}
		}
	}
	return b
}

func DecodeLock(b []byte) (Lock, error) {
	if len(b) < 19 {
		return Lock{}, fmt.Errorf("%w: lock is %d bytes, want at least 19", ErrCorruptRecord, len(b))
	}
	l := Lock{
		StartTS:   binary.BigEndian.Uint64(b[0:8]),
		TTLMillis: binary.BigEndian.Uint64(b[8:16]),
		Kind:      Kind(b[16]),
	}
	n := int(binary.BigEndian.Uint16(b[17:19]))
	if len(b) < 19+n {
		return Lock{}, fmt.Errorf("%w: lock claims a %d-byte primary in %d bytes",
			ErrCorruptRecord, n, len(b))
	}
	if rest := b[19+n:]; len(rest) > 0 {
		if len(rest) < 5 || rest[0] != directLockTag {
			return Lock{}, fmt.Errorf("%w: lock has a %d-byte trailer this build cannot read",
				ErrCorruptRecord, len(rest))
		}
		vn := binary.BigEndian.Uint32(rest[1:5])
		if uint64(len(rest)) < 5+uint64(vn)+2 {
			return Lock{}, fmt.Errorf("%w: direct lock claims a %d-byte value in %d bytes",
				ErrCorruptRecord, vn, len(rest)-5)
		}
		l.Direct = true
		if vn > 0 {
			l.Value = append([]byte(nil), rest[5:5+vn]...)
		}
		counters, tail, err := decodeCounters(rest[5+vn:])
		if err != nil {
			return Lock{}, err
		}
		l.Counters = counters
		if l.Carried, err = decodeCarried(tail); err != nil {
			return Lock{}, err
		}
	}
	if n == 0 {
		// A lock with no primary is unresolvable: there is nowhere to ask
		// whether the transaction committed, and the key stays stuck.
		return Lock{}, fmt.Errorf("%w: lock names no primary", ErrCorruptRecord)
	}
	if !l.Kind.valid() {
		return Lock{}, fmt.Errorf("%w: lock kind %d", ErrCorruptRecord, b[16])
	}
	l.Primary = append([]byte(nil), b[19:19+n]...)
	return l, nil
}

// decodeCounters reads a direct lock's | n:2 | n x (key_len:2 | key |
// delta:8) |, returning what follows it.
func decodeCounters(b []byte) ([]CounterDelta, []byte, error) {
	n := int(binary.BigEndian.Uint16(b[0:2]))
	b = b[2:]
	var out []CounterDelta
	for i := 0; i < n; i++ {
		if len(b) < 2 {
			return nil, nil, fmt.Errorf("%w: direct lock's counter %d is truncated", ErrCorruptRecord, i)
		}
		kn := int(binary.BigEndian.Uint16(b[0:2]))
		if len(b) < 2+kn+8 {
			return nil, nil, fmt.Errorf("%w: direct lock's counter %d is truncated", ErrCorruptRecord, i)
		}
		out = append(out, CounterDelta{
			Key:   append([]byte(nil), b[2:2+kn]...),
			Delta: int64(binary.BigEndian.Uint64(b[2+kn : 2+kn+8])),
		})
		b = b[2+kn+8:]
	}
	return out, b, nil
}

// decodeCarried reads the carried rows' trailer, if any, which must
// consume the lock exactly.
func decodeCarried(b []byte) ([]kv.Op, error) {
	if len(b) == 0 {
		return nil, nil
	}
	if len(b) < 3 || b[0] != carriedTag {
		return nil, fmt.Errorf("%w: direct lock has %d trailing bytes", ErrCorruptRecord, len(b))
	}
	n := int(binary.BigEndian.Uint16(b[1:3]))
	b = b[3:]
	out := make([]kv.Op, 0, n)
	for i := 0; i < n; i++ {
		if len(b) < 2 {
			return nil, fmt.Errorf("%w: direct lock's carried row %d is truncated", ErrCorruptRecord, i)
		}
		kn := int(binary.BigEndian.Uint16(b[0:2]))
		if len(b) < 2+kn+4 {
			return nil, fmt.Errorf("%w: direct lock's carried row %d is truncated", ErrCorruptRecord, i)
		}
		vn := int(binary.BigEndian.Uint32(b[2+kn : 2+kn+4]))
		if len(b) < 2+kn+4+vn {
			return nil, fmt.Errorf("%w: direct lock's carried row %d is truncated", ErrCorruptRecord, i)
		}
		out = append(out, kv.Op{
			Key: append([]byte(nil), b[2:2+kn]...),
			Val: append([]byte(nil), b[2+kn+4:2+kn+4+vn]...),
		})
		b = b[2+kn+4+vn:]
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("%w: direct lock has %d trailing bytes", ErrCorruptRecord, len(b))
	}
	return out, nil
}

// IsPrimary reports whether this lock's key is its own transaction's primary
// — how a resolver knows it has reached the decision point.
func (l Lock) IsPrimary(userKey []byte) bool {
	return len(l.Primary) == len(userKey) && string(l.Primary) == string(userKey)
}

// Expired reports whether the lock's TTL has elapsed at nowMillis.
//
// Measured from StartTS's physical component, which comes from PD — so a
// coordinator's own clock cannot keep a dead transaction alive, and a
// reader's cannot kill a live one early.
//
// The layout comes from internal/hlc rather than a bare shift here. This
// package deliberately imports no other cluster package, and the previous
// version paid for that with a duplicated `>> 18` and a comment naming the
// constant it was copying — a pair that the compiler could not keep equal.
// hlc is a leaf, so importing it costs nothing and closes that gap.
//
// The addition is saturating. A lock carrying an absurd TTL would otherwise
// wrap to a small sum and read as expired, which is the one direction that
// loses data: a resolver would roll back a transaction that is very much
// alive.
// remaining is how long until the lock's TTL elapses at nowMillis, and
// zero once it has. A lock with no TTL never expires; a very long wait
// stands in for "never" so a caller sleeping on it is bounded by its
// context, not by this.
func (l Lock) remaining(nowMillis uint64) time.Duration {
	if l.TTLMillis == 0 {
		return time.Hour
	}
	if l.Expired(nowMillis) {
		return 0
	}
	deadline := uint64(hlc.Physical(l.StartTS)) + l.TTLMillis
	return time.Duration(deadline-nowMillis) * time.Millisecond
}

func (l Lock) Expired(nowMillis uint64) bool {
	if l.TTLMillis == 0 {
		return false
	}
	startMillis := uint64(hlc.Physical(l.StartTS))
	deadline := startMillis + l.TTLMillis
	if deadline < startMillis {
		return false // overflowed: treat as never expiring
	}
	return nowMillis > deadline
}

// WriteRecord is a transaction's decision for one key.
//
// Layout: | start_ts:8 | kind:1 |
type WriteRecord struct {
	StartTS uint64
	Kind    Kind
}

func (w WriteRecord) Encode() []byte {
	b := make([]byte, 0, 9)
	b = binary.BigEndian.AppendUint64(b, w.StartTS)
	return append(b, byte(w.Kind))
}

func DecodeWriteRecord(b []byte) (WriteRecord, error) {
	if len(b) != 9 {
		return WriteRecord{}, fmt.Errorf("%w: write record is %d bytes, want 9",
			ErrCorruptRecord, len(b))
	}
	w := WriteRecord{StartTS: binary.BigEndian.Uint64(b[0:8]), Kind: Kind(b[8])}
	if !w.Kind.valid() {
		return WriteRecord{}, fmt.Errorf("%w: write record kind %d", ErrCorruptRecord, b[8])
	}
	return w, nil
}

// Committed reports whether this record means the transaction committed.
func (w WriteRecord) Committed() bool { return w.Kind != KindRollback }
