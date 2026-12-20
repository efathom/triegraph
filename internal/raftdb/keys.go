// Package raftdb implements raft.Storage over Badger: the durable Raft log
// for every group on this node (spec §4.2, §7.1).
//
// It is a SEPARATE Badger instance from the partition data store. The two have
// opposite durability settings — the Raft log syncs on every write because a
// committed entry that is not on disk is a lost commit, and the data store does
// not because its contents are recoverable by replaying that log. Running one
// instance for both means choosing the wrong setting for one of them.
package raftdb

import "encoding/binary"

// Key layout: | group:8 | tag:1 | index:8 (entries only) |
//
// Group leads so one instance can hold every partition on the node and still
// truncate one group's log with a single range delete.
const (
	groupLen = 8
	tagLen   = 1
	hdrLen   = groupLen + tagLen
	// EntryKeyLen is the length of an entry key: header plus the index.
	EntryKeyLen = hdrLen + 8
)

type tag byte

const (
	tagEntry     tag = 0x01
	tagHardState tag = 0x02
	tagConfState tag = 0x03
	tagApplied   tag = 0x04
	tagTrunc     tag = 0x05
	tagSnapshot  tag = 0x06
	tagConfVer   tag = 0x07
	tagProvConfV tag = 0x08
	tagIdentity  tag = 0x09
)

// identityGroup is the reserved group the node identity is kept under:
// no partition (a uint32 id) and not PD's group 0.
const identityGroup = ^uint64(0)

// IdentityKey holds the node's store identity, the same record the data
// store keeps (see cluster.Node.loadIdentity). It is node-wide, not a
// group's, so it is never raft state.
func IdentityKey() []byte { return hdr(identityGroup, tagIdentity) }

func hdr(group uint64, t tag) []byte {
	k := make([]byte, hdrLen, EntryKeyLen)
	binary.BigEndian.PutUint64(k, group)
	k[groupLen] = byte(t)
	return k
}

// GroupPrefix covers every key belonging to a group — used to drop a group
// wholesale when a partition moves off this node.
func GroupPrefix(group uint64) []byte {
	k := make([]byte, groupLen)
	binary.BigEndian.PutUint64(k, group)
	return k
}

// EntryPrefix covers a group's log entries and nothing else.
func EntryPrefix(group uint64) []byte { return hdr(group, tagEntry) }

// EntryKey encodes one log entry's key. Big-endian index, so a prefix scan
// returns entries in log order.
func EntryKey(group, index uint64) []byte {
	return binary.BigEndian.AppendUint64(hdr(group, tagEntry), index)
}

// ParseEntryIndex extracts the index from an entry key, reporting false for
// any key that is not one.
func ParseEntryIndex(k []byte) (uint64, bool) {
	if len(k) != EntryKeyLen || tag(k[groupLen]) != tagEntry {
		return 0, false
	}
	return binary.BigEndian.Uint64(k[hdrLen:]), true
}

// HardStateKey holds the marshalled raftpb.HardState (term, vote, commit).
func HardStateKey(group uint64) []byte { return hdr(group, tagHardState) }

// ConfStateKey holds the marshalled raftpb.ConfState as of the last applied
// conf change. raft needs it at restart before any entry is replayed.
func ConfStateKey(group uint64) []byte { return hdr(group, tagConfState) }

// ConfVerKey holds the group's ConfVer and the index it was reached at,
// 8 bytes each, big-endian: written with ConfStateKey, in one transaction.
func ConfVerKey(group uint64) []byte { return hdr(group, tagConfVer) }

// ProvisionalConfVerKey, when present, marks the group's ConfVer as a
// provisional count: kept by a store written before the ConfVer was, and
// not yet replaced by an exact one. See Storage.SetConfVerProvisional.
func ProvisionalConfVerKey(group uint64) []byte { return hdr(group, tagProvConfV) }

// AppliedKey holds the index this node's state machine has durably applied.
// It is what stops a restart from re-applying entries the KV store already has.
func AppliedKey(group uint64) []byte { return hdr(group, tagApplied) }

// TruncKey holds the (index, term) of the last entry discarded by compaction.
// The term matters on its own: raft asks for Term(FirstIndex()-1) to match a
// follower's log, so the entry can be gone while its term must not be.
func TruncKey(group uint64) []byte { return hdr(group, tagTrunc) }

// SnapshotKey holds the metadata of the most recent snapshot.
func SnapshotKey(group uint64) []byte { return hdr(group, tagSnapshot) }
