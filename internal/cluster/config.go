// Package cluster assembles the node: two Badger stores, one raftx.Group per
// hosted partition, the gRPC transport, and the state machine that applies
// committed write batches (spec §4.2, §7.1).
package cluster

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"google.golang.org/grpc"

	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
)

// Partition is one partition's membership.
type Partition struct {
	// Voters are the node ids in this partition's Raft group. Every one must
	// appear in Config.Peers.
	Voters []uint64 `json:"voters"`
	// Learners are non-voting replicas of this partition (spec §7.5). Each
	// must appear in Config.Peers. A learner receives and applies the log
	// and never votes, so it can never affect whether a write commits --
	// which is what lets analytics read one without touching the voters
	// serving OLTP.
	Learners []uint64 `json:"learners,omitempty"`
}

// Config is the static cluster topology.
//
// Static is the point in plan 1: there is no placement driver yet, so this
// comes from a file and never changes at runtime. Plan 2 replaces it, which
// is why nothing here is mutable.
type Config struct {
	NodeID uint64 `json:"node_id"`
	// Addr is this node's gRPC listen address.
	Addr string `json:"addr"`
	// AdvertiseAddr is the address other nodes dial this one at, which
	// the node reports to PD in its heartbeat; empty means Addr. It is how
	// a node no other node's configuration names is reached: their
	// registries look it up in PD's directory. Set it when Addr is not
	// dialable from elsewhere (a wildcard, say, or behind a NAT).
	AdvertiseAddr string `json:"advertise_addr"`
	// Listener, when set, is used instead of dialling Addr — the node
	// takes ownership and closes it. It is not serialisable and never
	// appears in a config file.
	//
	// It exists because reserving a port and binding it later is a race:
	// between the reservation closing its listener and the server opening
	// one, anything on the host can take that port — including this
	// process's own outbound loopback connections, which draw from the
	// same ephemeral range. A caller that must know the address before the
	// server starts (every multi-node test harness, since peers need each
	// other's addresses up front) can bind first and hand the socket over.
	Listener net.Listener `json:"-"`
	// Peers maps every node id in the cluster to its gRPC address,
	// including this node.
	Peers map[uint64]string `json:"peers"`
	// Partitions maps partition id to membership. A partition whose voters
	// do not include NodeID is not hosted here and is ignored.
	Partitions map[uint32]Partition `json:"partitions"`

	// RaftDir and DataDir are SEPARATE Badger instances with opposite
	// durability settings (spec §4.2). Pointing them at one directory would
	// corrupt both.
	RaftDir string `json:"raft_dir"`
	DataDir string `json:"data_dir"`

	// TickMS is the raft tick period; 0 means raftx's default.
	TickMS int `json:"tick_ms,omitempty"`

	// ManagedStore opens the data store in Badger's managed mode, where
	// every write carries an explicit commit timestamp and a read can ask
	// for a specific one. It is what makes a traversal spanning partitions
	// able to read one moment rather than each partition's latest, and
	// what Cypher write transactions commit at.
	//
	// Nil chooses (see managedByDefault): on a node that is the whole
	// cluster, a NEW data directory is managed when a timestamp source
	// exists -- PD, or exactly one partition -- and unmanaged otherwise. A
	// new directory on a node with peers has no default: it could be
	// joining a cluster in either mode, so Open refuses it until this is
	// set. The choice is recorded in the directory's
	// kv.ModeFile marker at creation, and a reopen follows the marker; an
	// explicit setting that contradicts it is refused. A directory holding
	// data without a marker predates it and is unmanaged unless set.
	//
	// An unmanaged store serves reads and Go-API writes, and refuses Cypher
	// write statements (Node.WritesSupported).
	ManagedStore *bool `json:"managed_store,omitempty"`
	// LinksPD says the caller will link this node to PD (StartPDLink)
	// though PD above is empty -- triegraphd's --pd flag. It counts as a
	// timestamp source for ManagedStore's default and nothing else. Not
	// serialisable; a config file names PD in PD.
	LinksPD bool `json:"-"`
	// GCInterval is how often the Raft log is truncated; 0 means raftdb's
	// default.
	GCInterval time.Duration `json:"gc_interval,omitempty"`

	// CloseInterval is how often a partition leader that has applied
	// nothing since the last tick proposes a CloseCommand, so an idle
	// partition's newest timestamp keeps advancing. 0 means one second;
	// negative disables it. Off regardless on an unmanaged store, which has
	// no timestamps to advance.
	CloseInterval time.Duration `json:"close_interval,omitempty"`

	// MVCCGCHorizon is how far behind the wall clock the transactional
	// keyspace's GC safe point trails. A snapshot read older than this is
	// refused with txn.ErrSnapshotTooOld rather than answered from
	// reclaimed versions, so it must sit far above any read a client is
	// expected to hold, and above the Percolator lock TTL so no live
	// transaction's versions are ever reclaimed. 0 means the default, 10
	// minutes; anything under a minute is clamped up. See Node.RunGC.
	MVCCGCHorizon time.Duration `json:"mvcc_gc_horizon,omitempty"`
	// SnapshotEntries no longer changes anything: a partition is copied
	// when a follower needs a copy, not every so many entries, and its log
	// is truncated by the GC loop (GCInterval). It is kept so that a
	// configuration naming it still loads.
	SnapshotEntries uint64 `json:"snapshot_entries,omitempty"`
	// The three below tune when a lagging follower is sent a copy rather
	// than the log. They exist for tests, which want copies in seconds, and
	// are not operator settings: the defaults are the production policy,
	// and a short HoldLaggingFor would turn every slow follower into a
	// stream of whole-partition copies. Hence no JSON names.
	//
	// LogKeepEntries is how many applied entries a partition's log keeps
	// below its applied index, so a follower a little behind catches up
	// from the log rather than by a copy; 0 means raftdb's default (1024).
	LogKeepEntries uint64 `json:"-"`
	// LogGCInterval is how often the Raft logs are truncated; 0 means
	// GCInterval.
	LogGCInterval time.Duration `json:"-"`
	// HoldLaggingFor is how long a leader keeps the log a follower it has
	// heard from still needs, so that a slow follower is not sent a whole
	// copy; 0 means raftx's default (5 minutes).
	HoldLaggingFor time.Duration `json:"-"`
	// SnapshotDir is where partition copies are written to be sent, and
	// staged as they are received; empty means a snapshots directory in
	// DataDir. A copy is refused when it would leave this directory's disk
	// short of space.
	SnapshotDir string `json:"snapshot_dir,omitempty"`
	// SnapshotBytesPerSec caps the bandwidth of every copy this node sends,
	// all transfers together, so that catching up a replica does not crowd
	// out client traffic on a shared link. 0 means no cap.
	SnapshotBytesPerSec int64 `json:"snapshot_bytes_per_sec,omitempty"`
	// DataStore, when set, sizes the data store's memory: its block cache,
	// memtables and compactors. Only kv.Options' BlockCacheSize,
	// MemTableSize, NumMemtables and NumCompactors are read, and a zero
	// keeps the default; the directory and mode come from DataDir and
	// ManagedStore. It exists for
	// tests that run several nodes in one process with small caches, so
	// that memory which grows with the data is not hidden behind caches
	// filling; production keeps the defaults.
	DataStore *kv.Options `json:"-"`
	// RaftStore, when set, sizes the raft log's store the same way, for the
	// same tests; nil keeps Badger's defaults.
	RaftStore *raftdb.Sizes `json:"-"`
	// InstallBatchHook, when set, is called before each batch of a copy is
	// installed, counting from 1. An error stops the install at that batch,
	// as a crash there would, leaving the install marker set. It exists for
	// tests that kill a replica part way through an install; production
	// never sets it.
	InstallBatchHook func(pid uint32, batch int) error `json:"-"`
	// ReceiveCopyHook, when set, is called as a copy begins to arrive,
	// before anything is held or deleted for it, with the copy's id. An
	// error refuses the copy, and its sender retries later. It exists for
	// tests that order two copies' arrival; production never sets it.
	ReceiveCopyHook func(pid uint32, id string) error `json:"-"`
	// IdentityWriteHook, when set, is called between the two writes of a
	// new store identity (see loadIdentity). An error ends the open there,
	// as a crash between the writes would. It exists for tests of that
	// crash; production never sets it.
	IdentityWriteHook func() error `json:"-"`
	// MergeDonorWait is how long an acceptor replica applying a merge
	// waits for its own copy of the donor to reach the seal before it
	// stops; 0 means 30 seconds (see applyMerge). It exists for tests,
	// which stop an acceptor in seconds; production keeps the default.
	MergeDonorWait time.Duration `json:"-"`
	// DonorRetention is how long a merged-away partition's group, log and
	// rows are kept on a replica after it applied the merge, so a replica
	// that is behind can still bring its own copy of the donor up to the
	// seal from peers. 0 means five minutes. See applyMerge.
	DonorRetention time.Duration `json:"donor_retention,omitempty"`
	// SealTimeout is how long a donor may stay sealed for a merge that has
	// not applied before its leader aborts the merge in the acceptor's log
	// and unseals it. A merge's proposer that dies after sealing would
	// otherwise leave the donor's range unwritable forever. 0 means two
	// minutes; negative disables the sweeper. See runSealSweeper.
	SealTimeout time.Duration `json:"seal_timeout,omitempty"`

	// PD maps PD node ids to addresses. Empty means no control plane: the
	// static Partitions map above is the whole topology, which is plan 1's
	// behaviour and still what most tests use.
	PD map[uint64]string `json:"pd,omitempty"`
	// HeartbeatInterval is how often to report to PD; 0 means 5s.
	HeartbeatInterval time.Duration `json:"heartbeat_interval,omitempty"`

	// RegisterServices are extra gRPC services registered on this node's
	// server before it starts serving. Not serialisable; never in a config
	// file.
	//
	// A hook rather than a registration in Open, because the PIE run service
	// lives in internal/server, which imports THIS package — so this package
	// cannot name it, and the dependency cannot be turned around without a
	// cycle. rpc.ExpansionService avoids the problem by living in
	// internal/rpc over an interface this package implements; the run service
	// cannot, because it opens fragments and runs algorithms.
	//
	// Registered BEFORE Serve, and that is not a preference: grpc-go panics
	// on a RegisterService that follows Serve, and a service registered too
	// late is not a slow service, it is a missing one.
	//
	// The hook is handed the Node so a service that needs one can be built
	// here rather than after Open returns. It cannot be built after: Open
	// starts serving before it returns, so a caller that waited would be
	// registering too late. The Node's stores, peer registry and id are set
	// by this point; its raft groups are not, and nothing a service does at
	// registration time may touch them.
	RegisterServices []func(*grpc.Server, *Node) `json:"-"`
}

// StoreMode is an explicit ManagedStore setting.
func StoreMode(managed bool) *bool { return &managed }

// managedByDefault is ManagedStore's default for a new data directory, or
// nil when there is none this node can vouch for.
//
// The default is managed when commit timestamps have a source that orders
// them -- PD, or a single partition, where the node's local counter has
// nothing to order against (see commitTS) -- and unmanaged otherwise.
//
// But only a node that is the whole cluster may take it. Every replica of
// a partition must run in one mode (applyOps and InstallSnapshot refuse a
// command or snapshot from the other), and a new directory on a node with
// peers cannot tell bootstrapping a new cluster from joining an existing
// one -- a replacement replica of a cluster whose stores predate the mode
// marker, say, which are unmanaged. Choosing from its own config would
// bring it up in a mode its peers do not share. So it has no default, and
// Open refuses it until managed_store is set.
func (c Config) managedByDefault() *bool {
	if !c.soleMember() {
		return nil
	}
	return StoreMode(len(c.PD) > 0 || c.LinksPD || len(c.Partitions) == 1)
}

// soleMember reports whether this node is the cluster's only member: the
// only peer, and the only voter of every partition, with no learners.
func (c Config) soleMember() bool {
	if len(c.Peers) > 1 {
		return false
	}
	for _, p := range c.Partitions {
		if len(p.Learners) > 0 {
			return false
		}
		for _, v := range p.Voters {
			if v != c.NodeID {
				return false
			}
		}
	}
	return true
}

// Advertise is the address this node reports to PD for others to dial:
// AdvertiseAddr, or Addr when that is unset.
func (c Config) Advertise() string {
	if c.AdvertiseAddr != "" {
		return c.AdvertiseAddr
	}
	return c.Addr
}

// Validate rejects topologies that would produce a node which starts and
// then quietly never elects.
func (c Config) Validate() error {
	if c.NodeID == 0 {
		return errors.New("cluster: NodeID 0 is not a valid identity")
	}
	if c.Addr == "" {
		return errors.New("cluster: Addr is required")
	}
	if _, ok := c.Peers[c.NodeID]; !ok {
		return fmt.Errorf("cluster: Peers has no address for this node (%d)", c.NodeID)
	}
	if c.RaftDir == "" || c.DataDir == "" {
		return errors.New("cluster: RaftDir and DataDir are both required")
	}
	if ra, err := filepath.Abs(c.RaftDir); err == nil {
		if da, err := filepath.Abs(c.DataDir); err == nil && ra == da {
			return errors.New(
				"cluster: RaftDir and DataDir must be different directories — " +
					"they are separate Badger instances with opposite SyncWrites settings")
		}
	}
	if c.SnapshotBytesPerSec < 0 {
		// The pacer would read it as no cap at all: a typo'd sign would
		// lift the very limit the operator meant to set.
		return fmt.Errorf("cluster: SnapshotBytesPerSec is %d; use 0 for no cap", c.SnapshotBytesPerSec)
	}
	for id, a := range c.PD {
		if id == 0 || a == "" {
			return fmt.Errorf("cluster: PD entry %d has an empty id or address", id)
		}
	}
	// An empty partition map is allowed: it is a coordinator-only node,
	// which hosts nothing and forwards every transactional step and read
	// to a holder over TxnSteps. Everything hazardous about a topology is
	// still checked below (a partition with no voters, a voter with no
	// address).
	for pid, p := range c.Partitions {
		if len(p.Voters) == 0 {
			return fmt.Errorf("cluster: partition %d has no voters", pid)
		}
		for _, v := range p.Voters {
			if _, ok := c.Peers[v]; !ok {
				return fmt.Errorf("cluster: partition %d lists voter %d, which is not in Peers", pid, v)
			}
		}
	}
	return nil
}

// Hosts reports whether this node is a voter in a partition.
//
// Deliberately not extended to cover learners: every quorum and
// replica-health decision reads this, and it must go on meaning voter.
// HostsAsLearner is the separate question.
func (c Config) Hosts(pid uint32) bool {
	for _, v := range c.Partitions[pid].Voters {
		if v == c.NodeID {
			return true
		}
	}
	return false
}

// HostsAsLearner reports whether this node is a non-voting replica of a
// partition.
func (c Config) HostsAsLearner(pid uint32) bool {
	for _, v := range c.Partitions[pid].Learners {
		if v == c.NodeID {
			return true
		}
	}
	return false
}
