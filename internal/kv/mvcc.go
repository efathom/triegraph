package kv

import "encoding/binary"

// The three Percolator families (spec §7.3), as tags in this keyspace rather
// than as Badger's own MVCC. Percolator needs a lock family no engine
// provides; managed mode conflicts with the replication path; and lock
// resolution has to be inspectable.
const (
	// TagTxnData holds one version of a value: | pid | 0x0C | userkey | ^start_ts |
	TagTxnData Tag = 0x0C
	// TagTxnLock is the in-doubt marker: | pid | 0x0D | userkey |. At most
	// one per user key — that uniqueness IS the write-write conflict check.
	TagTxnLock Tag = 0x0D
	// TagTxnWrite is the commit record: | pid | 0x0E | userkey | ^commit_ts |
	TagTxnWrite Tag = 0x0E
)

// complement flips a timestamp so that HIGHER timestamps sort EARLIER.
//
// This is what lets a read at read_ts seek FORWARD to userkey|^read_ts and
// take the first hit as the newest visible version. Storing timestamps
// ascending would need a reverse iterator on every read, and reverse
// iteration in an LSM costs materially more than forward.
//
// Getting this backwards does not fail loudly: it returns an older version,
// which looks exactly like data.
func complement(ts uint64) uint64 { return ^ts }

// DataKey encodes one version of a user key.
func DataKey(pid uint32, userKey []byte, startTS uint64) []byte {
	return appendTS(versionedPrefix(pid, TagTxnData, userKey), startTS)
}

// LockKey encodes a user key's lock slot. There is at most one, which is
// what makes "is this key locked?" a point lookup rather than a scan.
func LockKey(pid uint32, userKey []byte) []byte {
	return versionedPrefix(pid, TagTxnLock, userKey)
}

// WriteKey encodes one commit (or rollback) record.
func WriteKey(pid uint32, userKey []byte, commitTS uint64) []byte {
	return appendTS(versionedPrefix(pid, TagTxnWrite, userKey), commitTS)
}

// DataPrefix covers every version of one user key.
func DataPrefix(pid uint32, userKey []byte) []byte {
	return versionedPrefix(pid, TagTxnData, userKey)
}

// WritePrefix covers every commit record of one user key.
func WritePrefix(pid uint32, userKey []byte) []byte {
	return versionedPrefix(pid, TagTxnWrite, userKey)
}

// DataSeek is where a read at readTS starts: the first key at or after it is
// the newest version at or below readTS, if one exists under the prefix.
func DataSeek(pid uint32, userKey []byte, readTS uint64) []byte {
	return DataKey(pid, userKey, readTS)
}

// WriteSeek is DataSeek for commit records.
func WriteSeek(pid uint32, userKey []byte, readTS uint64) []byte {
	return WriteKey(pid, userKey, readTS)
}

func versionedPrefix(pid uint32, t Tag, userKey []byte) []byte {
	k := make([]byte, HdrLen, HdrLen+len(userKey)+8)
	putHdr(k, pid, t)
	return append(k, userKey...)
}

func appendTS(k []byte, ts uint64) []byte {
	return binary.BigEndian.AppendUint64(k, complement(ts))
}

// ParseVersionedKey splits a data or write key into its user key and
// timestamp.
func ParseVersionedKey(k []byte) ([]byte, uint64, bool) {
	if len(k) < HdrLen+8 {
		return nil, 0, false
	}
	switch Tag(k[PIDLen]) {
	case TagTxnData, TagTxnWrite:
	default:
		return nil, 0, false
	}
	ts := complement(binary.BigEndian.Uint64(k[len(k)-8:]))
	return k[HdrLen : len(k)-8], ts, true
}
