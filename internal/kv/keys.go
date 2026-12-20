// Package kv defines Triegraph's partition-local key encoding and the
// storage-engine abstraction. Keys are big-endian so that lexicographic
// byte order equals tuple order (required by the LTJ cursor contract).
//
// Layout (all keys prefixed with partition ID):
//
//	| pid:4B | tag:1B | payload... |
//
// Tags (spec §4.2):
//
//	0x01 adjacency-out:  src:8  etype:2  dst:8  seq:8
//	0x02 adjacency-in:   dst:8  etype:2  src:8  seq:8
//	0x03 vertex prop:    vid:8  propID:2
//	0x04 vertex stub:    vid:8
//	0x05 label index:    labelID:2  vid:8
//	0x06 prop index:     labelID:2  propID:2  enc(val)  vid:8
//	0x07 replica dir:    vid:8
//	0x08 stats
//	0x09 apply state:    (no payload) — the Raft index this partition's data
//	                     reflects, written in the same batch as that data
//	0x0B partition range: (no payload) — the half-open vid range this
//	                      partition owns, [lo:8 | hi:8]. Absent means "all".
//	0x0A external ID dict
//	0x0C walk table:     RESERVED. Nothing writes it. Walk tables are
//	                     arena-resident and rebuilt at compaction like the
//	                     Ring; the tag is held so a later milestone that does
//	                     need them durable has one waiting rather than
//	                     changing an on-disk format to get it.
package kv

import (
	"encoding/binary"
	"math"
)

type Tag byte

const (
	TagAdjOut         Tag = 0x01
	TagAdjIn          Tag = 0x02
	TagVertexProp     Tag = 0x03
	TagVertexStub     Tag = 0x04
	TagLabelIndex     Tag = 0x05
	TagPropIndex      Tag = 0x06
	TagReplicaDir     Tag = 0x07
	TagStats          Tag = 0x08
	TagApplyState     Tag = 0x09
	TagExtID          Tag = 0x0A
	TagPartitionRange Tag = 0x0B
	// TagWalkTable is RESERVED and unwritten: index.WalkTable is arena-resident
	// and rebuilt from the Ring after every compaction, so nothing persists
	// it. It holds 0x0F (not 0x0C, which collided with TagTxnData in mvcc.go)
	// so a future writer cannot land in the transactional data family.
	// Persisting a walk table is a spec-level decision, not a tag-level one;
	// see the Ring encoding discussion (spec §4.3).
	TagWalkTable Tag = 0x0F

	// TagTxnGC holds the partition's MVCC safe point (tag 0x10): the
	// timestamp below which txn.GC has reclaimed versions, and therefore
	// below which a snapshot read must be REFUSED rather than answered
	// from whatever survived. Written by GC, monotonic, read by txn.Get.
	TagTxnGC Tag = 0x10

	// TagSealed marks a partition closed to writes ahead of a merge; the
	// value is the donor's log index of the seal. See cluster.SealCommand.
	TagSealed Tag = 0x11

	// TagRetired is a tombstone for a partition this node has merged away
	// and dropped. It lives under the RESERVED meta partition 0, not under
	// the retired partition's own prefix -- that prefix is DropPrefix'd
	// when the partition is dropped, so a marker there would go with it.
	// It stops a merged-away partition that is still in the static config
	// from being re-bootstrapped fresh at the next Open, which resurrects
	// a group id the cluster's surviving replicas still lead at a high
	// index -- an etcd/raft "tocommit out of range" panic. Its key body is
	// the retired partition id; the meta partition is never a real
	// partition, so DropPrefix never touches it and discoverPartitions
	// (which keys on TagPartitionRange under real pids) never mistakes it
	// for one.
	TagRetired Tag = 0x12

	// TagMergeOutcome records, under the ACCEPTOR's prefix, how a sealed
	// merge ended: absorbed, or aborted before it applied. Its key body is
	// the donor's id and the seal's index. A replicated record in the
	// acceptor's own log state, because that log is where a late merge and
	// its abort are ordered -- each consults it to reject the other. Not a
	// vid-keyed tag, so ExtractRange never moves it.
	TagMergeOutcome Tag = 0x13

	// TagInstalling marks a partition whose snapshot install is under way.
	// Under the RESERVED meta partition, as TagRetired is and for the same
	// reason: an install drops the partition's own prefix. The value is
	// one byte while the install runs and empty once it is done.
	TagInstalling Tag = 0x14

	// TagReplicaState is this node's record of a partition replica it
	// holds: normal, placeholder or tombstone (see cluster.ReplicaRecord).
	// The records are the node's topology: Open starts what they name.
	// Under the RESERVED meta partition, as TagRetired is and for the same
	// reason: a tombstone must outlive the drop of the partition's prefix.
	TagReplicaState Tag = 0x15

	// TagReplicasSeeded marks, under the meta partition, that this node
	// has written its replica records from what it hosted at the upgrade.
	// Written once, with those records; a node whose seed held none is
	// upgraded all the same.
	TagReplicasSeeded Tag = 0x16

	// TagStoreIdentity is, under the meta partition, the store id and
	// random incarnation this data directory was created for. Written
	// once, on the directory's first open; PD refuses a heartbeat whose
	// incarnation is not the one it recorded for the id.
	TagStoreIdentity Tag = 0x17
	// TagLeftoverDonor is, under the meta partition, a donor this node
	// still holds after the acceptor replica that stopped short of
	// absorbing it was removed here: retired once PD's directory proves
	// the merge. Keyed by the donor; the value is the acceptor and the
	// conf_ver it was removed at.
	TagLeftoverDonor Tag = 0x18
)

// Merge outcome values (see TagMergeOutcome).
const (
	MergeOutcomeMerged  byte = 'm'
	MergeOutcomeAborted byte = 'a'
)

// MergeOutcomeKey is where acceptor records how the merge of `from` sealed
// at sealIndex ended.
func MergeOutcomeKey(acceptor, from uint32, sealIndex uint64) []byte {
	k := make([]byte, HdrLen+PIDLen+8)
	putHdr(k, acceptor, TagMergeOutcome)
	binary.BigEndian.PutUint32(k[HdrLen:], from)
	binary.BigEndian.PutUint64(k[HdrLen+PIDLen:], sealIndex)
	return k
}

// MetaPID is the reserved partition id under which node-wide meta records
// (retirement tombstones) live. Never a real partition on a storage node.
const MetaPID = 0

// PartitionSealedKey is where a sealed partition records its seal.
func PartitionSealedKey(pid uint32) []byte {
	k := make([]byte, HdrLen)
	putHdr(k, pid, TagSealed)
	return k
}

// RetiredKey is the tombstone for a merged-away partition. See TagRetired.
func RetiredKey(pid uint32) []byte {
	k := make([]byte, HdrLen+PIDLen)
	putHdr(k, MetaPID, TagRetired)
	binary.BigEndian.PutUint32(k[HdrLen:], pid)
	return k
}

// InstallingKey marks an unfinished snapshot install. See TagInstalling.
func InstallingKey(pid uint32) []byte {
	k := make([]byte, HdrLen+PIDLen)
	putHdr(k, MetaPID, TagInstalling)
	binary.BigEndian.PutUint32(k[HdrLen:], pid)
	return k
}

// InstallingPrefix is the scan prefix for every InstallingKey.
func InstallingPrefix() []byte {
	k := make([]byte, HdrLen)
	putHdr(k, MetaPID, TagInstalling)
	return k
}

// RetiredPrefix is the scan prefix for every retirement tombstone.
func RetiredPrefix() []byte {
	k := make([]byte, HdrLen)
	putHdr(k, MetaPID, TagRetired)
	return k
}

// LeftoverDonorKey marks donor as left behind here. See TagLeftoverDonor.
func LeftoverDonorKey(donor uint32) []byte {
	k := make([]byte, HdrLen+PIDLen)
	putHdr(k, MetaPID, TagLeftoverDonor)
	binary.BigEndian.PutUint32(k[HdrLen:], donor)
	return k
}

// LeftoverDonorPrefix is the scan prefix for every LeftoverDonorKey.
func LeftoverDonorPrefix() []byte {
	k := make([]byte, HdrLen)
	putHdr(k, MetaPID, TagLeftoverDonor)
	return k
}

// MetaPIDOf reads the partition id from a meta record's key: a
// RetiredKey, an InstallingKey, a ReplicaStateKey or a LeftoverDonorKey.
func MetaPIDOf(k []byte) uint32 { return binary.BigEndian.Uint32(k[HdrLen:]) }

// TxnGCSafePointKey is where a partition records how far its MVCC garbage
// collection has advanced.
func TxnGCSafePointKey(pid uint32) []byte {
	k := make([]byte, HdrLen)
	putHdr(k, pid, TagTxnGC)
	return k
}

const (
	PIDLen     = 4
	TagLen     = 1
	HdrLen     = PIDLen + TagLen
	AdjKeyLen  = HdrLen + 8 + 2 + 8 + 8 // 31 bytes
	StubKeyLen = HdrLen + 8
	PropKeyLen = HdrLen + 8 + 2
)

func putHdr(k []byte, pid uint32, t Tag) {
	binary.BigEndian.PutUint32(k[0:], pid)
	k[4] = byte(t)
}

// PutStatsHdr writes | pid | TagStats | sub | into k, the common prefix of
// every statistics/catalog key. k must be at least HdrLen+2 bytes.
func PutStatsHdr(k []byte, pid uint32, sub uint16) {
	putHdr(k, pid, TagStats)
	binary.BigEndian.PutUint16(k[HdrLen:], sub)
}

// AdjOutKey encodes pid | 0x01 | src | etype | dst | seq.
func AdjOutKey(pid uint32, src uint64, etype uint16, dst, seq uint64) []byte {
	k := make([]byte, AdjKeyLen)
	putHdr(k, pid, TagAdjOut)
	binary.BigEndian.PutUint64(k[5:], src)
	binary.BigEndian.PutUint16(k[13:], etype)
	binary.BigEndian.PutUint64(k[15:], dst)
	binary.BigEndian.PutUint64(k[23:], seq)
	return k
}

// AdjInKey encodes pid | 0x02 | dst | etype | src | seq (reverse adjacency).
func AdjInKey(pid uint32, dst uint64, etype uint16, src, seq uint64) []byte {
	k := make([]byte, AdjKeyLen)
	putHdr(k, pid, TagAdjIn)
	binary.BigEndian.PutUint64(k[5:], dst)
	binary.BigEndian.PutUint16(k[13:], etype)
	binary.BigEndian.PutUint64(k[15:], src)
	binary.BigEndian.PutUint64(k[23:], seq)
	return k
}

// AdjOutPrefix is the seek prefix for the out-adjacency of (src, etype).
func AdjOutPrefix(pid uint32, src uint64, etype uint16) []byte {
	k := make([]byte, HdrLen+8+2)
	putHdr(k, pid, TagAdjOut)
	binary.BigEndian.PutUint64(k[5:], src)
	binary.BigEndian.PutUint16(k[13:], etype)
	return k
}

// AdjInPrefix is the seek prefix for the in-adjacency of (dst, etype).
func AdjInPrefix(pid uint32, dst uint64, etype uint16) []byte {
	k := make([]byte, HdrLen+8+2)
	putHdr(k, pid, TagAdjIn)
	binary.BigEndian.PutUint64(k[5:], dst)
	binary.BigEndian.PutUint16(k[13:], etype)
	return k
}

// AdjOutSeekKey positions a cursor at (src, etype, dst, seq=0) — the first
// edge to dst (used by LTJ Seek).
func AdjOutSeekKey(pid uint32, src uint64, etype uint16, dst uint64) []byte {
	return AdjOutKey(pid, src, etype, dst, 0)
}

// ParseAdjKey decodes any adjacency key (tag 0x01 or 0x02). For TagAdjIn,
// src/dst are returned in semantic order (src is the edge's source).
func ParseAdjKey(k []byte) (pid uint32, tag Tag, src uint64, etype uint16, dst, seq uint64) {
	pid = binary.BigEndian.Uint32(k[0:])
	tag = Tag(k[4])
	a := binary.BigEndian.Uint64(k[5:])
	etype = binary.BigEndian.Uint16(k[13:])
	b := binary.BigEndian.Uint64(k[15:])
	seq = binary.BigEndian.Uint64(k[23:])
	if tag == TagAdjOut {
		return pid, tag, a, etype, b, seq
	}
	return pid, tag, b, etype, a, seq
}

func VertexStubKey(pid uint32, vid uint64) []byte {
	k := make([]byte, StubKeyLen)
	putHdr(k, pid, TagVertexStub)
	binary.BigEndian.PutUint64(k[5:], vid)
	return k
}

func VertexPropKey(pid uint32, vid uint64, prop uint16) []byte {
	k := make([]byte, PropKeyLen)
	putHdr(k, pid, TagVertexProp)
	binary.BigEndian.PutUint64(k[5:], vid)
	binary.BigEndian.PutUint16(k[13:], prop)
	return k
}

func LabelIndexKey(pid uint32, label uint16, vid uint64) []byte {
	k := make([]byte, HdrLen+2+8)
	putHdr(k, pid, TagLabelIndex)
	binary.BigEndian.PutUint16(k[5:], label)
	binary.BigEndian.PutUint64(k[7:], vid)
	return k
}

// LabelIndexPrefix is the seek prefix for all vids holding label.
func LabelIndexPrefix(pid uint32, label uint16) []byte {
	k := make([]byte, HdrLen+2)
	putHdr(k, pid, TagLabelIndex)
	binary.BigEndian.PutUint16(k[5:], label)
	return k
}

// ReplicaDirKey maps vid -> []pid (partitions holding a stub of vid).
func ReplicaDirKey(pid uint32, vid uint64) []byte {
	k := make([]byte, StubKeyLen)
	putHdr(k, pid, TagReplicaDir)
	binary.BigEndian.PutUint64(k[5:], vid)
	return k
}

// EncodeOrderableUint64 maps an int64 domain value to an order-preserving
// uint64 for use inside TagPropIndex keys (flip the sign bit).
func EncodeOrderableUint64(v int64) uint64 { return uint64(v) ^ (1 << 63) }

// EncodeOrderableFloat64 is the IEEE-754 order-preserving transform.
func EncodeOrderableFloat64(f float64) uint64 {
	b := math.Float64bits(f)
	if b&(1<<63) != 0 {
		return ^b // negative: invert all bits
	}
	return b | (1 << 63) // non-negative: set sign bit
}

// AppliedIndexKey holds the Raft index this partition's DATA reflects.
//
// It lives in kvdb rather than the Raft store on purpose. raftdb syncs on
// every write and kvdb does not, so after a crash raftdb's applied index can
// be ahead of the data. Recovering from that number would skip entries that
// were never applied. This one is written in the same batch as the data it
// describes, so it cannot be ahead of it.
//
// Its value is the index followed by the partition's newest applied store
// timestamp, 16 bytes big-endian; an older 8-byte value is the index alone.
// See cluster.ErrStaleTimestamp.
func AppliedIndexKey(pid uint32) []byte {
	k := make([]byte, HdrLen)
	putHdr(k, pid, TagApplyState)
	return k
}

// PartitionPrefix covers every key in a partition. It is what a snapshot
// dumps and what an install drops.
func PartitionPrefix(pid uint32) []byte {
	k := make([]byte, PIDLen)
	binary.BigEndian.PutUint32(k, pid)
	return k
}

// PartitionRangeKey holds the half-open vertex-id range a partition owns.
//
// It lives in kvdb rather than only in PD's directory because the store must
// be able to refuse a stale-routed write WITHOUT consulting PD — a check
// that needed a round trip would be on the write path.
func PartitionRangeKey(pid uint32) []byte {
	k := make([]byte, HdrLen)
	putHdr(k, pid, TagPartitionRange)
	return k
}

// ReplicaStateKey is this node's replica record for pid. See
// TagReplicaState; read its partition id back with MetaPIDOf.
func ReplicaStateKey(pid uint32) []byte {
	k := make([]byte, HdrLen+PIDLen)
	putHdr(k, MetaPID, TagReplicaState)
	binary.BigEndian.PutUint32(k[HdrLen:], pid)
	return k
}

// ReplicasSeededKey marks that the replica records were seeded. See
// TagReplicasSeeded.
func ReplicasSeededKey() []byte {
	k := make([]byte, HdrLen)
	putHdr(k, MetaPID, TagReplicasSeeded)
	return k
}

// StoreIdentityKey holds this data directory's store identity. See
// TagStoreIdentity.
func StoreIdentityKey() []byte {
	k := make([]byte, HdrLen)
	putHdr(k, MetaPID, TagStoreIdentity)
	return k
}

// ReplicaStatePrefix is the scan prefix for every ReplicaStateKey.
func ReplicaStatePrefix() []byte {
	k := make([]byte, HdrLen)
	putHdr(k, MetaPID, TagReplicaState)
	return k
}
