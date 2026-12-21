package cluster

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftdb"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// ErrNotHosted is returned for a partition this node is not a voter in.
var ErrNotHosted = errors.New("cluster: partition is not hosted on this node")

// Node is one process in the cluster.
type Node struct {
	cfg   Config
	raft  *raftdb.DB
	data  *kv.Store
	reg   *rpc.Registry
	tr    *rpc.Transport
	gsrv  *grpc.Server
	lis   net.Listener
	gcOff chan struct{}

	// incarnation is the token this data directory was created with; see
	// loadIdentity. Every heartbeat carries it.
	incarnation uint64
	// refused is closed, with refusal set, when PD refuses this store;
	// see refuse.
	refused    chan struct{}
	refusal    error
	refuseOnce sync.Once

	// snaps holds the partition copies this node builds and receives, in
	// snapDir.
	snaps   *snapfile.Dir
	snapDir string
	// copiesBuilt and copiesInstalled count the copies this node has
	// written for a follower and installed from a leader; see CopyStats.
	copiesBuilt, copiesInstalled atomic.Uint64
	// installedCopies is the copies installed here, oldest first, kept
	// for tests: InstalledCopiesForTest.
	installedMu     sync.Mutex
	installedCopies []InstalledCopy
	// copyProgress is, per partition, the bytes of copies received and
	// installed here since the node started: reported to PD, for which it
	// is an add's progress while the copy moves (see copyMoved).
	copyMu       sync.Mutex
	copyProgress map[uint32]uint64
	// placeholderSince is when each placeholder here was made, or, for one
	// made before this start, when the node opened it. Under mu.
	placeholderSince map[uint32]time.Time
	// pdEvery is the PD heartbeat interval StartPDLink runs at, in
	// nanoseconds; 0 before it runs.
	pdEvery atomic.Int64

	// closeDelay delays each of the closer's proposals, in nanoseconds: a
	// test seam for a slow close.
	closeDelay atomic.Int64
	// closeDecided, when set, is told of each close the closer decides on,
	// with when it read the applied index it judged idle: a test seam for
	// judging the decision rather than when the close landed.
	closeDecided atomic.Pointer[func(pid uint32, read time.Time)]
	// retiring holds the timers that retire merged-away donors; see
	// applyMerge. Cancelled on Close.
	retiring map[uint32]*time.Timer
	// pdRemoved and pdStrikes are checkRemovals' verdicts and evidence:
	// partitions PD places elsewhere while this node never applied its
	// removal. Guarded by mu.
	pdRemoved map[uint32]bool
	pdStrikes map[uint32]int
	// unfilled holds the partitions running here as placeholders no copy
	// has filled: they never vote and never campaign. Set as the group
	// starts, cleared once the install's record is synced. Guarded by mu.
	unfilled map[uint32]bool
	// removedPending holds, by partition, the conf_ver of a removal its
	// group applied before startGroup had made it one of groups -- on a
	// replay as it starts -- for startGroup to drop it once it has.
	// Guarded by mu.
	removedPending map[uint32]uint64
	// placeMu serialises creating and dropping placeholders, and the
	// install that fills one. dropping holds the placeholders being
	// dropped, whose fill is refused. Guarded by placeMu.
	placeMu  sync.Mutex
	dropping map[uint32]bool
	// wholeRangeLogged holds the partitions heldRange has logged as taken
	// for the whole keyspace, so it says so once each.
	wholeRangeLogged sync.Map // uint32 -> bool
	// installDecidedHook, when set (tests only), runs in completeInstall
	// between deciding the install's completing write and making it.
	installDecidedHook func(pid uint32)
	// removalTombstonedHook, when set (tests only), runs in dropRemoved
	// once the tombstone is synced and before the rows and log are
	// dropped; an error it returns stops the drop there, as a crash would.
	removalTombstonedHook func(pid uint32) error
	// removalBatchHook, when set (tests only), runs in dropRemoved just
	// before the tombstone's batch is written; an error it returns fails
	// the batch, as a failed write would.
	removalBatchHook func(pid uint32) error
	// afterSealHook, when set (tests only), runs in Merge between the
	// donor's seal and the merge proposal: the window in which a merge can
	// become invalid after it has sealed.
	afterSealHook func()

	// unsealLogged holds the seals whose "acceptor retired without
	// absorbing it" message has been logged, so a retry does not repeat it.
	unsealLogged sync.Map // sealKey -> struct{}

	// serveErr records how the gRPC server exited. Serve returns non-nil on
	// Stop (called by Close) as well as on real failures, so this is
	// diagnostics, not a health signal: non-nil after Close is expected.
	serveMu  sync.Mutex
	serveErr error

	// pd is the timestamp source for a managed store, set by StartPDLink.
	// nil means no PD, which is legal for a single-partition cluster and
	// refused for a larger one — see commitTS.
	pd atomic.Pointer[pd.Client]
	// confVerDir is PD's directory as adoptConfVers last read it, and
	// when: read at most every confVerDirEvery. StartPDLink's goroutine
	// only, after its first call.
	confVerDir   *pd.Directory
	confVerDirAt time.Time
	// tsFn, when set, stands in for PD as the timestamp source. A test
	// seam: it lets a test count and shape allocations.
	tsFn atomic.Pointer[func(context.Context) (uint64, error)]
	// loops counts every background goroutine that uses the stores: the
	// raft log GC, the MVCC GC, the value-log janitor, the PD heartbeat,
	// the closer, the seal sweeper and the goroutines they start. Close
	// waits for them before closing the stores: a raft log GC pass that
	// outlived Close synced a closed data store, and Badger panicked.
	loops sync.WaitGroup
	// stopped is cancelled as Close begins, so that what a background
	// goroutine waits on -- PD, a peer, a proposal -- ends with the node
	// rather than at its own timeout, and Close's wait for loops is short.
	stopped context.Context
	stop    context.CancelFunc
	// localTS is the single-partition fallback when there is no PD. It
	// orders writes within one partition and nowhere else, which is
	// exactly the scope commitTS allows it.
	//
	// Seeded from the store's highest existing version at open, NOT from
	// zero. A node restarted over data written at PD timestamps would
	// otherwise stamp new writes below everything already there, where no
	// read at a current timestamp can see them: accepted, acknowledged
	// and gone.
	localTS atomic.Uint64

	// listeners see every batch the state machine lands, after it lands;
	// installListeners see a Raft snapshot replace a partition's state
	// wholesale. Guarded by mu. See OnApply and OnSnapshotInstall.
	listeners        []ApplyListener
	installListeners []func(pid uint32, ts uint64)
	// dropListeners hear of a partition this node stops hosting for good.
	dropListeners []func(pid uint32)

	mu     sync.RWMutex
	groups map[uint32]*raftx.Group
	// writeMu serialises Simulate+propose per partition.
	//
	// Simulate runs a closure against the CURRENT store state and returns
	// its effects; ProposeWait then replicates them. Between those two
	// steps another write can apply, so a closure that READS before it
	// writes — a uniqueness check, a Percolator prewrite — can pass its
	// check against state that is stale by the time its own entry applies.
	// Six concurrent writers all saw "no conflict" and all committed the
	// same key.
	//
	// The cost is one in-flight write per partition. That is the honest
	// price of making read-then-write closures sound; TiKV pays it as
	// per-key latches, which is finer-grained and much more machinery.
	//
	// It is an economy, not the guarantee: the reads a batch carries are
	// what refuse a closure that decided from moved state (see Write). So
	// it is given up once a proposal turns out slow -- a failover can take
	// as long as it likes, and one lost proposal must not hold up every
	// write behind it.
	writeMu map[uint32]*latch
	// newest is each partition's L, the newest store timestamp it has
	// applied, mirrored from its applied state; see newestTS. Managed
	// stores only.
	newest map[uint32]uint64
	// locks is each partition's held direct-mode transaction locks, which
	// hold its published closed timestamp back; see locks.go.
	locks *lockIndex
	// published is each partition's highest ClosedTS answered so far,
	// which ClosedTS never goes below; see closedTS. Guarded by mu.
	published map[uint32]uint64

	// snapSrv receives copies; Close waits for its receives to end.
	snapSrv *rpc.SnapshotServer

	closeOnce sync.Once
}

// Open brings the node up: both stores, a group per hosted partition, and
// the gRPC server.
//
// It does NOT campaign. A node that elects itself on startup would disrupt a
// running group every time an operator restarted a follower.
func Open(cfg Config) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	applyTestKnobs(&cfg)
	n := &Node{
		cfg:              cfg,
		groups:           map[uint32]*raftx.Group{},
		writeMu:          map[uint32]*latch{},
		pdRemoved:        map[uint32]bool{},
		pdStrikes:        map[uint32]int{},
		unfilled:         map[uint32]bool{},
		placeholderSince: map[uint32]time.Time{},
		dropping:         map[uint32]bool{},

		removedPending: map[uint32]uint64{},
		newest:         map[uint32]uint64{},
		locks:          newLockIndex(),
		published:      map[uint32]uint64{},
		gcOff:          make(chan struct{}),
		refused:        make(chan struct{}),
	}
	n.stopped, n.stop = context.WithCancel(context.Background())

	var err error
	// fail closes the half-open node and reports the cause together with
	// any cleanup error, so an Open failure never swallows the Close.
	fail := func(err error) (*Node, error) {
		return nil, errors.Join(err, n.Close())
	}
	raftSizes := raftdb.Sizes{}
	if cfg.RaftStore != nil {
		raftSizes = *cfg.RaftStore
	}
	if n.raft, err = raftdb.OpenSized(cfg.RaftDir, raftSizes); err != nil {
		return nil, err
	}
	managed, err := kv.ResolveMode(cfg.DataDir, false, cfg.ManagedStore, cfg.managedByDefault())
	if errors.Is(err, kv.ErrNoMode) {
		err = fmt.Errorf("%w: node %d has peers, so its new data directory %s may be joining a cluster "+
			"in either mode; set managed_store to the mode of the cluster's existing stores "+
			"(false for stores created before the store-mode marker)", err, cfg.NodeID, cfg.DataDir)
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("cluster: %w", err), n.raft.Close())
	}
	dataOpts := kv.Options{Dir: cfg.DataDir, Managed: managed}
	if sz := cfg.DataStore; sz != nil {
		// Only the sizes: where the store is and what it holds are the
		// node's to say, not a test's.
		dataOpts.BlockCacheSize, dataOpts.MemTableSize = sz.BlockCacheSize, sz.MemTableSize
		dataOpts.NumMemtables, dataOpts.NumCompactors = sz.NumMemtables, sz.NumCompactors
	}
	if n.data, err = kv.Open(dataOpts); err != nil {
		return nil, errors.Join(err, n.raft.Close())
	}
	// Before anything else reads the directory: one created for another
	// store is refused whole. And before the counter below is seeded, so
	// it starts above the identity's version on a managed store.
	if n.incarnation, err = n.loadIdentity(); err != nil {
		return fail(err)
	}
	// Seed the fallback timestamp counter above whatever the store already
	// holds. See the localTS field comment: starting from zero over
	// existing data stamps new writes underneath it, where no current read
	// can see them.
	n.localTS.Store(n.data.MaxVersion())
	// Before anything can open a catalog on the store: see unlinkedNames.
	if needsPDNames(cfg) {
		catalog.UseAllocator(n.data, unlinkedNames{})
	}
	if n.reg, err = rpc.NewRegistry(cfg.NodeID, cfg.Peers); err != nil {
		return fail(err)
	}
	n.snapDir = cfg.SnapshotDir
	if n.snapDir == "" {
		n.snapDir = filepath.Join(cfg.DataDir, "snapshots")
	}
	if n.snaps, err = snapfile.OpenDir(n.snapDir); err != nil {
		return fail(fmt.Errorf("cluster: open the copy directory: %w", err))
	}
	files := nodeSnapshotFiles{n}
	n.tr = rpc.NewTransport(n.reg, rpc.TransportOptions{
		Snapshots:           files,
		SnapshotBytesPerSec: cfg.SnapshotBytesPerSec,
	})

	// The listener comes up before the groups: a peer may Step a message at
	// us the instant our first outbound heartbeat lands.
	if cfg.Listener != nil {
		n.lis = cfg.Listener
	} else if n.lis, err = net.Listen("tcp", cfg.Addr); err != nil {
		return fail(fmt.Errorf("cluster: listen on %s: %w", cfg.Addr, err))
	}
	n.gsrv = grpc.NewServer(rpc.ServerOptions()...)
	rpc.RegisterRaftTransportServer(n.gsrv, rpc.NewServer(n))
	n.snapSrv = rpc.NewSnapshotServer(n, files, 0)
	rpc.RegisterSnapshotTransferServer(n.gsrv, n.snapSrv)
	rpc.RegisterExpansionServer(n.gsrv, rpc.NewExpansionService(n))
	rpc.RegisterTxnStepsServer(n.gsrv, &txnStepsServer{n: n})
	// Extra services go on before Serve: grpc-go panics on a
	// RegisterService that follows it, so there is no "register it later"
	// option, only a missing service.
	for _, reg := range cfg.RegisterServices {
		reg(n.gsrv, n)
	}
	go func() {
		if err := n.gsrv.Serve(n.lis); err != nil {
			n.serveMu.Lock()
			n.serveErr = err
			n.serveMu.Unlock()
		}
	}()

	// Before anything below reads a partition's rows.
	torn, err := n.recoverInstalls()
	if err != nil {
		return fail(err)
	}
	if cfg.keepsRecords() {
		if err := n.startFromRecords(torn); err != nil {
			return fail(err)
		}
	} else if err := n.startFromConfig(torn); err != nil {
		return fail(err)
	}

	n.loops.Add(1)
	go func() {
		defer n.loops.Done()
		n.runLogGC(cfg)
	}()
	horizon := cfg.MVCCGCHorizon
	if horizon == 0 {
		horizon = 10 * time.Minute
	}
	n.RunGC(n.gcOff, cfg.GCInterval, horizon)
	n.runCloser(n.gcOff, cfg.CloseInterval)
	n.runSealSweeper(n.gcOff, cfg.SealTimeout)
	// The value-log janitor was written but never started: nothing called
	// Store.Janitor, so RunValueLogGC ran only inside the raft GC loop's
	// ValueLogGC pass. It shares the gcOff lifecycle -- Close stops it, and
	// waits for it.
	n.loops.Add(1)
	go func() {
		defer n.loops.Done()
		n.data.Janitor(n.gcOff)
	}()
	return n, nil
}

// startFromRecords starts a node that keeps replica records: from its
// records, written first from what it hosts if it has none yet.
func (n *Node) startFromRecords(torn []uint32) error {
	discovered, err := n.discoverPartitions(torn)
	if err != nil {
		return err
	}
	seeded, err := n.recordsSeeded()
	if err != nil {
		return err
	}
	if !seeded {
		if err := n.seedReplicaRecords(discovered); err != nil {
			return err
		}
	}
	// As below, and before anything starts: a leftover donor is
	// tombstoned here, so it is not started.
	if err := n.dropLeftoverDonors(); err != nil {
		return err
	}
	if err := n.dropLeftoverRemoved(); err != nil {
		return err
	}
	return n.startRecorded(discovered)
}

// startFromConfig starts a node with no PD from its static config, and
// the split children its range records show.
func (n *Node) startFromConfig(torn []uint32) error {
	for pid, p := range n.cfg.Partitions {
		if !n.cfg.Hosts(pid) {
			continue
		}
		// A partition this node merged away is not resurrected from the
		// static config: surviving replicas still lead that group id at a
		// high index, and a fresh bootstrap here would collide and panic
		// etcd/raft. See retireDonor.
		if retired, err := n.isRetired(pid); err != nil {
			return err
		} else if retired {
			continue
		}
		if err := n.startGroup(pid, p); err != nil {
			return err
		}
	}

	// Learners start with NO peer list, so they do not bootstrap
	// themselves into a configuration. etcd/raft has no learner form of
	// raft.Peer, so a node that bootstraps with a peer list is a voter
	// whatever the directory says; a learner's membership arrives as the
	// ConfChangeAddLearnerNode the leader replicates.
	for pid := range n.cfg.Partitions {
		if !n.cfg.HostsAsLearner(pid) || n.cfg.Hosts(pid) {
			continue
		}
		if retired, err := n.isRetired(pid); err != nil {
			return err
		} else if retired {
			continue
		}
		if err := n.startGroup(pid, Partition{}); err != nil {
			return err
		}
	}

	// Partitions created by a split are not in the static config; their
	// range record is the evidence they exist.
	discovered, err := n.discoverPartitions(torn)
	if err != nil {
		return err
	}
	// A donor this replica merged away but had not yet retired when it
	// last stopped: its group is not restarted (no range record), so it
	// can serve no laggard from here, and its rows and log are dead
	// weight. Drop them now.
	if err := n.dropLeftoverDonors(); err != nil {
		return err
	}
	for pid, voters := range discovered {
		if _, ok := n.cfg.Partitions[pid]; ok {
			continue
		}
		if retired, err := n.isRetired(pid); err != nil {
			return err
		} else if retired {
			continue
		}
		if err := n.startGroup(pid, Partition{Voters: voters}); err != nil {
			return err
		}
	}

	return nil
}

// runLogGC truncates the raft logs until Close. See raftdb.RunGC.
func (n *Node) runLogGC(cfg Config) {
	logEvery := cfg.LogGCInterval
	if logEvery == 0 {
		logEvery = cfg.GCInterval
	}
	n.raft.RunGC(n.gcOff, raftdb.GCConfig{
		Interval:    logEvery,
		KeepEntries: cfg.LogKeepEntries,
		ValueLogGC:  true,
		// Truncation stops at what the DATA store has applied, not at
		// raftdb's index: the two diverge after a crash, and recovery
		// replays from the data store's. See GCConfig.AppliedFloor.
		AppliedFloor: n.appliedFloor,
		// The data store runs without fsync. Each pass reads the floors
		// first and then runs this, so that everything a floor reported
		// is durable before the log is truncated to it; a floor read after
		// the sync could count writes the sync never saw.
		SyncData: func() error { return syncDataForLogGC(n.data) },
	})
}

// ErrClosing refuses work that arrives once the node has begun to close.
var ErrClosing = errors.New("cluster: node is closing")

// syncDataForLogGC is the raft log GC's sync of the data store, a
// variable so that a test can hold a pass inside it.
var syncDataForLogGC = (*kv.Store).Sync

// TopologyKind says which side of a split or merge an event reports.
type TopologyKind uint8

const (
	TopologySplit      TopologyKind = iota + 1 // on the parent: Other = new pid, At = split vid
	TopologyBorn                               // on the child:  Other = parent,  At = split vid
	TopologyMergedFrom                         // on the acceptor: Other = donor
	TopologyMergedInto                         // on the donor:    Other = acceptor
)

// Topology is a split or merge as a listener sees it: which partitions
// are related and where, never the rows that moved. Rows move by copy
// under a new partition id, so mirroring them as ops would hand a
// consumer thousands of events that change no edge in the graph.
type Topology struct {
	Kind  TopologyKind
	Other uint32
	At    uint64
}

// ApplyEvent is one applied batch on one partition.
type ApplyEvent struct {
	PID uint32
	// TS is the store timestamp the batch landed at (the log index on an
	// unmanaged store, so it still orders within a partition). A direct
	// transaction's commit is reported at its commit_ts instead, where its
	// rows are: that can be below TS of events already reported, but never
	// at or below an earlier event's NewestTS.
	TS uint64
	// Ops is nil for a topology or close event.
	Ops []kv.Op
	// NewestTS is the partition's published closed timestamp after this
	// batch (ClosedTS): time on it has reached this value, and no
	// transaction holding a lock on it can still commit at or below it.
	// Zero on an unmanaged store.
	NewestTS uint64
	// Topology is set for split and merge events only.
	Topology *Topology
}

// ApplyListener observes applied batches.
type ApplyListener func(ApplyEvent)

// OnApply registers a listener. It runs on the group's apply goroutine,
// after the batch is durable and before the next entry applies, so it
// must be quick and must never call back into the node. Ops are the
// state machine's own slices: read them, do not keep them.
func (n *Node) OnApply(fn ApplyListener) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.listeners = append(n.listeners, fn)
}

// OnSnapshotInstall registers a listener for a Raft snapshot install: the
// partition's rows were replaced without passing through the apply path,
// so an apply listener's view of the partition is stale through ts (the
// newest version installed on a managed store, the log index otherwise).
// Same rules as OnApply: quick, and no calls back into the node.
func (n *Node) OnSnapshotInstall(fn func(pid uint32, ts uint64)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.installListeners = append(n.installListeners, fn)
}

// OnPartitionDropped registers a listener for a partition this node stops
// serving: a merged-away donor once its retention ends (its group stopped,
// its rows dropped), or a replica moved off this node (its group idle).
// Quick, and no calls back into the node.
func (n *Node) OnPartitionDropped(fn func(pid uint32)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropListeners = append(n.dropListeners, fn)
}

func (n *Node) notifyDropped(pid uint32) {
	n.mu.RLock()
	ls := n.dropListeners
	n.mu.RUnlock()
	for _, fn := range ls {
		fn(pid)
	}
}

func (n *Node) notifyInstalled(pid uint32, ts uint64) {
	n.mu.RLock()
	ls := n.installListeners
	n.mu.RUnlock()
	for _, fn := range ls {
		fn(pid, ts)
	}
}

// notifyApplied tells every listener about a landed batch. It must run
// after the batch's L is set, so the event's NewestTS covers the batch.
func (n *Node) notifyApplied(pid uint32, storeTS, index uint64, ops []kv.Op) {
	n.emit(pid, storeTS, index, ops, nil)
}

// emit builds and delivers one event. storeTS is the store timestamp, or
// the log index where the store has none.
func (n *Node) emit(pid uint32, storeTS, index uint64, ops []kv.Op, topo *Topology) {
	n.mu.RLock()
	ls := n.listeners
	n.mu.RUnlock()
	if len(ls) == 0 {
		return
	}
	ts := storeTS
	if ts == 0 {
		ts = index
	}
	// Zero is what an unmanaged store reports, and a listener then takes
	// the batch's own timestamp for L. On a managed store that would be a
	// promise nobody made, so a failed read reports a floor that moves
	// nothing.
	l, err := n.closedTS(pid)
	if err != nil && n.data.Managed() {
		l = 1
	}
	ev := ApplyEvent{PID: pid, TS: ts, Ops: ops, NewestTS: l, Topology: topo}
	for _, fn := range ls {
		fn(ev)
	}
}

// ConfState is the partition group's current Raft configuration. Voters
// and learners are separate lists in it, which is the distinction
// replica-health counting depends on.
func (n *Node) ConfState(pid uint32) *raftpb.ConfState {
	g, err := n.group(pid)
	if err != nil {
		return &raftpb.ConfState{}
	}
	return g.ConfState()
}

// IsLeader reports whether this node currently leads pid.
func (n *Node) IsLeader(pid uint32) bool { return n.LeaderID(pid) == n.cfg.NodeID }

// IsLearner reports whether this node is a non-voting replica of pid.
//
// Read from the group's ConfState rather than the static config, because
// membership changes at runtime: a learner promoted to voter must stop
// answering yes here the moment the ConfChange applies. Before the
// ConfChange that adds it arrives, a learner is neither -- which is
// honest, and is why ReadBarrier refuses rather than guessing.
func (n *Node) IsLearner(pid uint32) bool {
	g, err := n.group(pid)
	if err != nil {
		return false
	}
	return contains(g.ConfState().GetLearners(), n.cfg.NodeID)
}

// RemovedFrom reports whether pid's group runs here but its configuration
// no longer includes this node: the replica was moved away. An empty
// configuration (a learner not yet added) is not a removal.
func (n *Node) RemovedFrom(pid uint32) bool {
	g, err := n.group(pid)
	if err != nil {
		return false
	}
	if n.pdSaysRemoved(pid) {
		return true
	}
	cs := g.ConfState()
	if len(cs.GetVoters()) == 0 && len(cs.GetLearners()) == 0 {
		return false
	}
	return !isMember(cs, n.cfg.NodeID)
}

// emptyConf reports whether cs names no one: a learner not yet added, or
// a placeholder no copy has filled.
func emptyConf(cs *raftpb.ConfState) bool {
	return len(cs.GetVoters()) == 0 && len(cs.GetVotersOutgoing()) == 0 &&
		len(cs.GetLearners()) == 0 && len(cs.GetLearnersNext()) == 0
}

// isMember reports whether id is in cs in any role, joint halves included.
func isMember(cs *raftpb.ConfState, id uint64) bool {
	return contains(cs.GetVoters(), id) || contains(cs.GetVotersOutgoing(), id) ||
		contains(cs.GetLearners(), id) || contains(cs.GetLearnersNext(), id)
}

func (n *Node) startGroup(pid uint32, p Partition) error {
	// A placeholder starts with no peers, whatever the caller says, and
	// takes no part in elections until a copy fills it.
	var unfilled bool
	if n.cfg.keepsRecords() {
		r, ok, err := n.replicaRecord(pid)
		if err != nil {
			return err
		}
		if unfilled = ok && r.State == ReplicaPlaceholder; unfilled {
			p = Partition{}
		}
	}
	st, err := n.raft.Storage(uint64(pid))
	if err != nil {
		return err
	}
	peers := make([]raft.Peer, 0, len(p.Voters))
	for _, v := range p.Voters {
		peers = append(peers, raft.Peer{ID: v})
	}
	// The applied index comes from kvdb, not from the Raft store: see
	// readAppliedIndex. raftdb's copy can be ahead after a crash.
	applied, newest, err := n.readAppliedState(pid)
	if err != nil {
		return err
	}
	// L is loaded with the index, before the group can apply anything
	// against it, and so are the locks holding it back.
	if err := n.rebuildLocks(pid); err != nil {
		return err
	}
	n.setNewestTS(pid, newest)
	g, err := raftx.StartGroup(raftx.GroupConfig{
		PartitionID: uint64(pid),
		Self:        n.cfg.NodeID,
		Peers:       peers,
		Storage:     st,
		Applied:     applied,
		// kvdb's record is the only one that moves with the rows, so an
		// absent one means no rows, not an index to look up elsewhere.
		AppliedKnown:   true,
		Apply:          func(i uint64, b []byte) error { return n.apply(pid, i, b) },
		Transport:      n.tr.ForGroup(uint64(pid)),
		TickMS:         n.cfg.TickMS,
		HoldLaggingFor: n.cfg.HoldLaggingFor,
		// A follower behind the log is sent a copy of the partition, built
		// when it needs one; that is what makes the GC loop's truncation
		// survivable.
		OpenSnapshot: func(i, term uint64, cs *raftpb.ConfState) (raftx.SnapshotBuild, error) {
			return n.OpenSnapshot(pid, i, term, cs)
		},
		Install:       func(i uint64, b []byte) error { return n.InstallSnapshot(pid, i, b) },
		InstallLegacy: func(i uint64, b []byte) error { return n.installLegacy(pid, i, b) },
		CheckSnapshot: func(_ uint64, b []byte) error { return n.CheckSnapshot(pid, b) },
		// A replica moved off this node (MOVE_REPLICA, or a PD remove)
		// gets no more entries. On a node that keeps replica records it
		// is dropped: stopped, tombstoned at the removal's conf_ver, and
		// its rows and log deleted (dropRemoved). A later re-add goes
		// through a placeholder and a full copy, never this log. A node
		// with no records has nothing to keep the partition down across a
		// restart -- its config would bootstrap it again -- so it keeps
		// the group and drops only what it holds for subscribers, its
		// delta ring.
		OnConfChange: func(cs *raftpb.ConfState) {
			switch {
			case isMember(cs, n.cfg.NodeID):
				if n.pdSaysRemoved(pid) {
					n.withdrawRemoval(pid) // re-added: see checkRemovals
				}
			case n.cfg.keepsRecords() && !emptyConf(cs):
				// The group's count, persisted before this runs: the
				// removal's conf_ver. (The second value is the index it
				// was reached at; ConfVer reads memory and cannot fail.)
				confVer, _ := st.ConfVer()
				n.dropRemovedLater(pid, confVer)
			default:
				n.notifyDropped(pid)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("cluster: start partition %d: %w", pid, err)
	}
	n.mu.Lock()
	select {
	case <-n.gcOff:
		// Close has taken the groups it stops: one started now -- by a
		// split applied on a group loop Close has yet to stop -- would run
		// on over closed stores.
		n.mu.Unlock()
		g.Stop()
		return fmt.Errorf("cluster: start partition %d: %w", pid, ErrClosing)
	case <-n.refused:
		// PD refused this store and stopGroups has taken, or is about to
		// take, the groups it stops: one started now would vote on under
		// an id PD no longer accepts. refuse closes refused before
		// stopGroups takes n.mu, so a group added before this check is
		// one stopGroups stops.
		n.mu.Unlock()
		g.Stop()
		return fmt.Errorf("cluster: start partition %d: %w", pid, ErrRefused)
	default:
	}
	// With the group, under one lock: Deliver never sees the group
	// without its mark. The record is read again: the group may have
	// finished an install already -- a torn one, redone as it starts --
	// and filled the placeholder before it was here to be unmarked. A
	// fill after this read takes n.mu after it, and unmarks it.
	n.groups[pid] = g
	if unfilled {
		r, ok, err := n.replicaRecord(pid)
		n.unfilled[pid] = err != nil || (ok && r.State == ReplicaPlaceholder)
		if _, ok := n.placeholderSince[pid]; !ok && n.unfilled[pid] {
			n.placeholderSince[pid] = time.Now()
		}
	}
	if _, ok := n.writeMu[pid]; !ok {
		n.writeMu[pid] = newLatch()
	}
	removedAt, removed := n.removedPending[pid]
	delete(n.removedPending, pid)
	n.mu.Unlock()
	if removed {
		n.dropRemovedLater(pid, removedAt)
	}
	return nil
}

// ServeErr reports how the gRPC server last exited, or nil if it is still
// running or never failed. Non-nil after Close is expected (Stop ends Serve
// with an error); it is recorded so a crash loop leaves evidence instead of
// a goroutine that vanished silently.
func (n *Node) ServeErr() error {
	n.serveMu.Lock()
	defer n.serveMu.Unlock()
	return n.serveErr
}

// latch is a mutex whose wait ends with a context.
type latch struct{ c chan struct{} }

func newLatch() *latch { return &latch{c: make(chan struct{}, 1)} }

// lock takes the latch and returns what releases it, which is safe to call
// more than once.
func (l *latch) lock(ctx context.Context) (unlock func(), err error) {
	select {
	case l.c <- struct{}{}:
		return sync.OnceFunc(func() { <-l.c }), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// writeLock returns the per-partition write latch.
//
// Lock ordering is n.mu -> per-partition latch, never the reverse: writeLock
// takes n.mu to look the latch up, so holding a latch across anything that
// acquires n.mu (startGroup, group, Close) deadlocks. The latch serialises
// Simulate+propose per partition; see writeMu.
func (n *Node) writeLock(pid uint32) *latch {
	n.mu.Lock()
	defer n.mu.Unlock()
	m, ok := n.writeMu[pid]
	if !ok {
		m = newLatch()
		n.writeMu[pid] = m
	}
	return m
}

func (n *Node) group(pid uint32) (*raftx.Group, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	g, ok := n.groups[pid]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrNotHosted, pid)
	}
	return g, nil
}

// Write runs fn once, replicates its effects, and returns when this node has
// applied them.
//
// fn runs on THIS node only, against a transaction that is discarded without
// committing. What crosses the wire is the list of key/value ops it produced
// — see kv.Simulate. Running fn on every replica instead would have each of
// them allocate their own vertex ids and diverge on the first CREATE.
//
// fn reads whatever THIS node has applied, and writeLock only excludes
// writers on this node. What makes a read-then-write closure sound against
// a writer on ANOTHER node is that the batch carries what fn read -- every
// point read's value fingerprint, every scan's window and hash -- and
// every replica checks those against its own state, in log order, before
// applying the effects (applyWrite). A closure that decided from state
// that has since moved is rejected on every replica alike, and Write
// re-runs it. Until this was so, two nodes allocating vertex ids at once
// handed out the same id every time (TestVertexIDsAreDistinctAcrossNodes),
// and three MERGEs of one pattern made three vertices.
//
// Not covered: reads made through a LabelCursor or an AdjCursor inside a
// write closure. The graph-aware helpers a write closure uses -- Get,
// ScanPrefix, ScanFrom, FirstLabelVertex -- are.

// commitTS is the timestamp a write's versions are stamped with.
//
// Zero on an unmanaged store, which ignores it.
//
// On a managed store it must ORDER ACROSS PARTITIONS, because that is the
// whole point: a traversal reads every partition as of one timestamp, and
// timestamps that do not compare make that meaningless. Only PD can say
// so, which is why a managed multi-partition cluster requires one.
//
// A single-partition managed cluster falls back to a local monotonic
// counter. That is sound precisely because there is no second partition
// to order against, and it is what keeps a single-node deployment working
// without PD. The moment a second partition exists it is refused -- see
// the check below -- because a silently non-ordering timestamp produces
// wrong answers rather than errors.
func (n *Node) commitTS(ctx context.Context, pid uint32) (uint64, error) {
	if !n.data.Managed() {
		return 0, nil
	}
	if f := n.tsFn.Load(); f != nil {
		return (*f)(ctx)
	}
	if c := n.pd.Load(); c != nil {
		return c.Timestamp(ctx)
	}
	if n.partitionCount() > 1 {
		return 0, fmt.Errorf(
			"cluster: partition %d: a managed multi-partition cluster needs PD for "+
				"commit timestamps; a local counter does not order across partitions", pid)
	}
	// Raised to the partition's L first. The counter is per node, and a
	// replica that has applied another node's writes would otherwise keep
	// stamping below them, have every proposal refused as stale, and climb
	// out one increment per round trip. L is what this replica has
	// applied, so after the refusal it reports (ProposeWait returns after
	// the local apply) the next stamp is above the L that refused it.
	l, err := n.newestTS(pid)
	if err != nil {
		return 0, err
	}
	for {
		cur := n.localTS.Load()
		if cur >= l || n.localTS.CompareAndSwap(cur, l) {
			break
		}
	}
	return n.localTS.Add(1), nil
}

// staleRetries counts proposals refused as stale and re-proposed at a
// fresh timestamp; see StaleRetries.
var staleRetries atomic.Uint64

// StaleRetries is how many proposals, process-wide, were refused with
// ErrStaleTimestamp and retried. A test that means to exercise the
// ordering rule checks it moved: passing because nothing raced proves
// nothing.
func StaleRetries() uint64 { return staleRetries.Load() }

// proposeFresh allocates a store timestamp, proposes the command encode
// builds at it, and waits for this node's apply. On ErrStaleTimestamp --
// another proposer's later-allocated timestamp reached the log first --
// it allocates a fresh one and proposes again, until ctx ends.
//
// A fresh timestamp is the whole remedy. PD allocates at the point of
// use and monotonically, so a timestamp taken after the refusal is above
// the L that refused it; one retry normally suffices, and no backoff is
// needed because nothing is contended but the ordering. Every proposer of
// a timestamped command comes through here (Write via writeOnce), so the
// verdict never reaches a caller except as the cause of a context ending.
//
// A proposal can also be LOST, with no error to anyone, when the leader
// that accepted it stops being one. Each attempt is therefore bounded, and
// one that has not applied here in time is proposed again, under ctx. The
// copies are the same bytes at the same timestamp, so on a managed store
// requireFresh lets at most one of them through, whichever command it is:
// after any copy is applied or refused, L is at least their timestamp. On
// an unmanaged store nothing refuses a late copy, which could land on top
// of a write that came after it, so only a command that is harmless twice
// (proposeOpts.idempotent) is sent again and any other waits for ctx.
//
// On an unmanaged store commitTS is zero and there is no stale verdict.
func (n *Node) proposeFresh(ctx context.Context, pid uint32, encode func(ts uint64) ([]byte, error)) error {
	return n.proposeWith(ctx, pid, proposeOpts{}, encode)
}

// ErrOutcomeUnknown is a proposal that may or may not have been applied,
// for a caller that must not simply propose it again.
var ErrOutcomeUnknown = errors.New("cluster: the proposal's outcome is unknown")

// proposeOpts tunes proposeWith.
type proposeOpts struct {
	// first, if not 0, is a timestamp already allocated, for the first
	// attempt: a caller closing many partitions at once takes one and
	// shares it. A stale verdict allocates afresh, as always.
	first uint64
	// idempotent says a command applied a second time, at a later
	// timestamp, after other commands have come between, changes nothing
	// or writes what it wrote before.
	idempotent bool
	// onSlow, if set, is called once, when an attempt has gone
	// unanswered for a whole resend bound.
	onSlow func()
}

// proposeWith is proposeFresh with options.
func (n *Node) proposeWith(ctx context.Context, pid uint32, o proposeOpts, encode func(ts uint64) ([]byte, error)) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	resend := n.data.Managed() || o.idempotent
	for {
		ts := o.first
		o.first = 0
		if ts == 0 {
			var err error
			if ts, err = n.commitTS(ctx, pid); err != nil {
				return err
			}
		}
		b, err := encode(ts)
		if err != nil {
			return err
		}
		installs := g.Installs()
		err = g.ProposeResend(ctx, b, resend, o.onSlow)
		if !errors.Is(err, ErrStaleTimestamp) {
			return err
		}
		// Refused: nothing at this timestamp was applied -- unless a
		// snapshot installed meanwhile carried this state machine past an
		// earlier copy, whose verdict nobody here then saw.
		if !o.idempotent && g.Installs() != installs {
			return fmt.Errorf("%w: partition %d caught up by snapshot while waiting: %w",
				ErrOutcomeUnknown, pid, err)
		}
		staleRetries.Add(1)
		if cerr := ctx.Err(); cerr != nil {
			return fmt.Errorf("%w (giving up: %v)", err, cerr)
		}
	}
}

// hasTimestampSource reports whether commitTS can answer: PD is linked, or
// at most one partition is hosted and the local counter is sound.
func (n *Node) hasTimestampSource() bool {
	return n.tsFn.Load() != nil || n.pd.Load() != nil || n.partitionCount() <= 1
}

// WritesSupported reports whether this node's store takes Cypher write
// transactions: nil, or an error matching exec.ErrWritesUnsupported that
// names the managed_store setting.
func (n *Node) WritesSupported() error {
	if n.data.Managed() {
		return nil
	}
	return fmt.Errorf("%w: this node's data directory is unmanaged; "+
		"managed_store is fixed when a data directory is created", exec.ErrWritesUnsupported)
}

// partitionCount is how many partitions this node hosts.
func (n *Node) partitionCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.groups)
}

func (n *Node) Write(ctx context.Context, pid uint32, fn func(*kv.Txn) error) error {
	// A conflict means the closure decided from state that had moved by
	// the time the log reached its entry -- a writer on another node got
	// there first. The closure is re-run against the new state, as
	// Badger's own Update would, for as long as the caller's context
	// allows. Before re-running, a read barrier: a follower that lost
	// re-simulated on its own applied state, which may not yet include
	// the entry that beat it, and would lose again the same way until it
	// did. Three nodes allocating from one counter starved two of them
	// past sixteen blind retries; with the barrier they share it.
	backoff := time.Millisecond
	for attempt := 0; ; attempt++ {
		err := n.writeOnce(ctx, pid, fn)
		if !errors.Is(err, ErrWriteConflict) {
			return err
		}
		// The barrier is itself bounded, and a failover can outlast it.
		// Nothing depends on it but progress, so running out of its time
		// with the caller's left only means trying the closure again.
		if berr := n.ReadBarrier(ctx, pid); berr != nil && (ctx.Err() != nil || !errors.Is(berr, context.DeadlineExceeded)) {
			return fmt.Errorf("%w (retry %d: barrier: %v)", err, attempt+1, berr)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: after %d attempts: %v", err, attempt+1, ctx.Err())
		case <-time.After(backoff + time.Duration(rand.Int64N(int64(backoff)))):
		}
		if backoff < 32*time.Millisecond {
			backoff *= 2
		}
	}
}

func (n *Node) writeOnce(ctx context.Context, pid uint32, fn func(*kv.Txn) error) error {
	if _, err := n.group(pid); err != nil {
		return err
	}
	// Held across Simulate AND the propose. That excludes writers on THIS
	// node; the reads carried in the batch are what exclude the others --
	// see WriteBatch.reads. The latch stays because it turns a local
	// contention into a wait rather than a conflict-and-retry.
	// Given up early if the propose turns out slow: see writeMu.
	unlock, err := n.writeLock(pid).lock(ctx)
	if err != nil {
		return fmt.Errorf("cluster: partition %d: waiting for the write latch: %w", pid, err)
	}
	defer unlock()

	ops, reads, err := n.data.SimulateReads(fn)
	if err != nil {
		return err // the closure failed; nothing is proposed
	}
	if len(ops) == 0 {
		return nil // a read-only closure has nothing to replicate
	}
	// Refuse a stale-routed write before it is proposed. Once a partition's
	// range narrows, a client that routed on the old directory would
	// otherwise write a vertex into a partition that no longer owns it —
	// invisible to every reader that routed correctly.
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	if err := checkRange(pid, r, ops); err != nil {
		return err
	}
	if err := n.requireUnsealed(pid); err != nil {
		return err
	}
	// The names this node has learned and pid's log may not carry yet go
	// in the same batch as the rows, so no replica can apply a row whose
	// id it cannot name: the name row and the row land together, through
	// the log, on every replica. Only once the entry commits are they
	// marked carried; a failed or conflicting batch landed neither.
	names, carried := catalog.Unlogged(n.data, pid)
	if len(names) > 0 {
		ops = append(names, ops...)
	}
	// A stale refusal re-proposes the SAME ops and reads at a fresh
	// timestamp, without re-running fn: the refused entry applied nothing
	// and checked nothing, and the reads are checked again, at apply, for
	// the new entry. A conflict is a different verdict, returned to Write,
	// which re-runs fn.
	if err := n.proposeWith(ctx, pid, proposeOpts{onSlow: unlock}, func(ts uint64) ([]byte, error) {
		return encodeCheckedBatch(pid, ops, reads, ts)
	}); err != nil {
		return err
	}
	if carried != nil {
		carried()
	}
	return nil
}

// WriteTxn replicates a transactional step as a COMMAND rather than as its
// effects, and returns the state machine's verdict.
//
// Write simulates its closure on THIS node and ships the resulting Sets, so
// a read-then-write closure decides from whatever this node has applied.
// That is sound only against writers on this same node, which is what
// writeLock covers. Every check internal/txn makes — prewrite's conflict
// check, commit's and rollback's lock checks — is read-then-write and is
// contended by coordinators on every other node, so those steps travel as
// commands and run at apply time, in log order, on state every replica
// agrees about.
//
// There is deliberately no writeLock here. Ordering comes from the Raft log,
// which is the only ordering that means anything across nodes, and holding a
// local latch as well would serialise this node's transactions for nothing.
//
// A rejection — a write conflict, another transaction's lock — comes back as
// the error, because raftx acks what Apply returned to the proposer. It is a
// verdict, not a fault: every replica reaches it identically from the same
// bytes.
func (n *Node) WriteTxn(ctx context.Context, pid uint32, c *rpc.TxnCommand) error {
	// The store version, chosen per attempt so every replica lands the rows
	// at the same one, and fresh on a stale refusal. Distinct from the
	// Percolator commit_ts the command may also carry, which is the
	// transaction's and never changes here.
	//
	// Only internal/txn's own keyspace (TagTxnLock, TagTxnData,
	// TagTxnWrite, the GC safe point) is written through here; graph rows
	// go through Write. That matters to the delta stream, which sees graph
	// rows only.
	// Idempotent, every step of both keyspaces: each finds its lock or its
	// decision already there and answers as it did before, or finds the
	// transaction decided and is refused. Coordinators and forwarders have
	// always retried them on an unanswered attempt.
	return n.proposeWith(ctx, pid, proposeOpts{idempotent: true}, func(ts uint64) ([]byte, error) {
		c.StoreTs = ts
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Txn{Txn: c}})
	})
}

// Read runs fn against the local data store at the latest local state.
//
// This is a LOCAL read: it reflects everything this node has applied, which
// on a follower may lag the leader. Linearizable reads need the ReadIndex
// barrier plus a wait for applied >= index, which is spec §7.4 and plan 3.
func (n *Node) Read(pid uint32, fn func(*kv.Txn) error) error {
	if _, err := n.group(pid); err != nil {
		return err
	}
	return n.data.ViewAt(0, fn)
}

// readAt reads at ts, or at latest when ts is zero.
//
// Zero means latest rather than "the beginning of time" because that is
// what every caller predating managed mode passes, and what an unmanaged
// store can offer at all.
func (n *Node) readAt(ts uint64, pid uint32, fn func(*kv.Txn) error) error {
	if ts == 0 {
		return n.Read(pid, fn)
	}
	return n.ReadAt(ts, pid, fn)
}

// ReadAt reads a partition as of ts on a managed store.
//
// This is what a traversal spanning partitions uses: every partition read
// at the SAME ts sees one moment, so the traversal cannot observe a write
// that landed while it was running. On an unmanaged store there are no
// timestamps to name and this is an error rather than a read at "latest",
// because silently ignoring the timestamp would return exactly the
// inconsistency the caller asked to avoid.
func (n *Node) ReadAt(ts uint64, pid uint32, fn func(*kv.Txn) error) error {
	if _, err := n.group(pid); err != nil {
		return err
	}
	if !n.data.Managed() {
		return fmt.Errorf("cluster: partition %d: reading at a timestamp needs a managed store", pid)
	}
	return n.data.ViewAt(ts, fn)
}

// AppliedThrough is a timestamp at or above every commit this node has
// applied to pid: a fresh one from the same source commits draw from (PD,
// or the local counter) on a managed store, the applied log index
// otherwise. A change feed born now marks its history as lost through
// this. It mints a timestamp rather than reading the store's MaxVersion,
// which Badger updates without synchronisation on its write path.
func (n *Node) AppliedThrough(ctx context.Context, pid uint32) (uint64, error) {
	if !n.data.Managed() {
		return n.AppliedIndex(pid)
	}
	return n.commitTS(ctx, pid)
}

// CommitTSForTest exposes commitTS to the cluster test package, which
// needs a timestamp between two writes to assert what a read at it sees.
//
// TEST-ONLY: it lives on the production type (rather than in a _test file)
// because the callers are in the external test/cluster package, which cannot
// use package-cluster test files. Production code must never call it: a
// timestamp minted outside a transaction orders nothing.
func (n *Node) CommitTSForTest(ctx context.Context, pid uint32) (uint64, error) {
	return n.commitTS(ctx, pid)
}

// RaftLogForTest reports how many entries partition pid's raft log holds and
// its newest snapshot's index and size. TEST-ONLY, as CommitTSForTest.
func (n *Node) RaftLogForTest(pid uint32) (entries, snapIndex uint64, snapSize int, err error) {
	st, err := n.raft.Storage(uint64(pid))
	if err != nil {
		return 0, 0, 0, err
	}
	snapIndex, snapSize = st.SnapshotInfo()
	return st.LogSize(), snapIndex, snapSize, nil
}

// Deliver routes an inbound raft message to its group (rpc.Router).
//
// A placeholder no copy has filled is asked nothing about elections: a
// vote request, or a leader's handover, is dropped unanswered. It holds no
// data, so its vote would elect a candidate whatever that candidate's log
// holds, and it must never count toward a quorum.
func (n *Node) Deliver(group uint64, m *raftpb.Message) error {
	pid := uint32(group)
	n.mu.RLock()
	g, ok := n.groups[pid]
	unfilled := n.unfilled[pid]
	n.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %d", ErrNotHosted, pid)
	}
	if unfilled && electionMessage(m.GetType()) {
		return nil
	}
	return g.Step(m)
}

// Campaign asks a partition to elect this node. Single-voter groups need it
// once after bootstrap; multi-voter groups elect on their own.
func (n *Node) Campaign(pid uint32) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	if n.isUnfilled(pid) {
		return fmt.Errorf("cluster: campaign for partition %d: %w", pid, ErrPlaceholder)
	}
	return g.Campaign()
}

// LeaderID reports a partition's known leader, 0 when unknown.
func (n *Node) LeaderID(pid uint32) uint64 {
	g, err := n.group(pid)
	if err != nil {
		return 0
	}
	return g.LeaderID()
}

// FirstIndex reports the first Raft index still retained for a partition.
// It rises above 1 only after compaction, so it is how a test tells a
// snapshot catch-up from an ordinary one.
func (n *Node) FirstIndex(pid uint32) (uint64, error) {
	if _, err := n.group(pid); err != nil {
		return 0, err
	}
	st, err := n.raft.Storage(uint64(pid))
	if err != nil {
		return 0, err
	}
	return st.FirstIndex()
}

// AppliedIndex reports how far this node's DATA has been applied for a
// partition, read from kvdb rather than from the Raft store.
func (n *Node) AppliedIndex(pid uint32) (uint64, error) {
	if _, err := n.group(pid); err != nil {
		return 0, err
	}
	return n.readAppliedIndex(pid)
}

// Close shuts the node down in reverse dependency order: stop accepting, stop
// proposing, then close the stores. Idempotent.
func (n *Node) Close() error {
	var first error
	n.closeOnce.Do(func() {
		close(n.gcOff)
		n.stop()
		if n.gsrv != nil {
			// Stop, NOT GracefulStop. GracefulStop blocks until every open
			// RPC returns, and the raft Stream is long-lived by design — it
			// ends when the PEER closes it, which a shutting-down node
			// cannot make happen. GracefulStop here deadlocks forever.
			n.gsrv.Stop() // also closes n.lis
		}
		if n.snapSrv != nil {
			// Stop ends a receive but does not wait for it. One still
			// closing its stage when the node is reopened on the same
			// directory would race the resume of its .part file.
			n.snapSrv.Wait()
		}
		n.mu.Lock()
		groups := make([]*raftx.Group, 0, len(n.groups))
		for _, g := range n.groups {
			groups = append(groups, g)
		}
		n.groups = map[uint32]*raftx.Group{}
		for pid, t := range n.retiring {
			// Stopped before it fired, its retirement never runs to end
			// its count in loops; one already running ends it itself.
			if t.Stop() {
				n.loops.Done()
			}
			delete(n.retiring, pid)
		}
		n.mu.Unlock()
		for _, g := range groups {
			g.Stop()
		}
		// Every background goroutine uses the stores (see loops): let
		// them finish before the stores are closed under them. gcOff is
		// closed, stopped is cancelled and the groups are stopped, so
		// nothing they wait on outlasts this.
		n.loops.Wait()
		if n.tr != nil {
			n.tr.Close()
		}
		for _, c := range []func() error{
			func() error {
				if n.reg == nil {
					return nil
				}
				return n.reg.Close()
			},
			func() error {
				if n.data == nil {
					return nil
				}
				return n.data.Close()
			},
			func() error {
				if n.raft == nil {
					return nil
				}
				return n.raft.Close()
			},
		} {
			if err := c(); err != nil && first == nil {
				first = err
			}
		}
	})
	return first
}
