package server

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/deltas"
	"triegraph/internal/features"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/sampling"
)

// ServingOptions tunes the sampling side of a node.
type ServingOptions struct {
	// MinRebuildInterval bounds how often RefreshSnapshot may rebuild one
	// partition's Ring. 0 means 30 s.
	MinRebuildInterval time.Duration
	// MaxPinnedRuns is passed to OpenSampler. 0 means 4096.
	MaxPinnedRuns int
	// FeaturesDir is where sealed feature group files go. Empty means
	// <data dir>/features.
	FeaturesDir string
	// DeltaRingBytes bounds each partition's change ring. Bytes, not
	// entries: a feature row is hundreds of bytes where an edge is a few
	// words. 0 means deltas.DefaultCapacityBytes (64 MiB).
	DeltaRingBytes int
}

// Serving holds a per-partition server.Node for every partition this
// cluster node hosts, each owning a Ring snapshot, for the sampling
// service. The daemon has one Node (hosted[0]) for the query engine and
// PIE reads Badger cursors; the Ring, which sampling needs, exists per
// partition only here.
type Serving struct {
	cn   *cluster.Node
	pc   *pd.Client
	opts ServingOptions

	hub *deltas.Hub

	mu    sync.Mutex
	parts map[uint32]*servedPartition

	// life bounds snapshot builds: they run detached from the request
	// that started them (see detached) and end when the Serving closes.
	life context.Context
	stop context.CancelFunc
}

type servedPartition struct {
	node      *Node
	building  buildLock // one rebuild at a time per partition
	lastBuild time.Time // guarded by building
	// built is set once the first rebuild has published a Ring. Open
	// checks it without the lock: a rebuild swaps the Ring atomically and
	// the old one serves until then, so sampling must not queue behind a
	// refresh that takes seconds.
	built atomic.Bool
	// groups is the current generation of feature groups, by name. Guarded
	// by Serving.mu; replaced wholesale by buildGroups.
	groups map[string]*features.Group
	// flights are the builds queued or running for this partition, by
	// kind ("ensure", "refresh"): every caller of a kind waits on the one
	// in flight. Guarded by Serving.mu. See detached.
	flights map[string]*flight
	// groupsTS is the snapshot timestamp groups were read at, replaced
	// with them under Serving.mu so a block's rows and its timestamp
	// never come from different generations.
	groupsTS uint64
}

// buildLock is a mutex whose wait ends with the waiter's context. A
// rebuild holds it across Settle -- a raft round trip, or as long as a
// partition without quorum makes it -- and every sampler, feature pull
// and refresh of the partition that finds no snapshot waits behind it; a
// sync.Mutex would hold each of them past its own deadline.
type buildLock chan struct{}

func (l buildLock) lock(ctx context.Context) error {
	select {
	case l <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l buildLock) unlock() { <-l }

func NewServing(cn *cluster.Node, pc *pd.Client, opts ServingOptions) *Serving {
	if opts.MinRebuildInterval <= 0 {
		opts.MinRebuildInterval = 30 * time.Second
	}
	if opts.MaxPinnedRuns <= 0 {
		opts.MaxPinnedRuns = 4096
	}
	if opts.DeltaRingBytes <= 0 {
		opts.DeltaRingBytes = deltas.DefaultCapacityBytes
	}
	s := &Serving{cn: cn, pc: pc, opts: opts, parts: map[uint32]*servedPartition{},
		hub: deltas.NewHub(opts.DeltaRingBytes)}
	s.life, s.stop = context.WithCancel(context.Background())
	// Every batch from here on feeds the rings. Changes applied before
	// this point are not in them, so each hosted partition's ring is born
	// with its history through now marked lost: a subscriber from an older
	// timestamp (one that outlived a restart, say) is told to resync
	// rather than served the gap as if nothing happened. A Raft snapshot
	// install replaces a partition's rows the same way and resets the
	// ring likewise.
	//
	// The listener goes first and the births after: a batch landing in
	// between is then either in the ring (newer than the birth, kept by
	// Reset) or covered by the birth's loss. The other order would drop a
	// batch newer than the birth without a word.
	cn.OnApply(func(e cluster.ApplyEvent) {
		s.hub.Apply(deltaBatch(e))
		s.reloadCatalog(e)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, pid := range cn.Partitions() {
		if cn.RemovedFrom(pid) {
			continue // moved off this node before the restart: no ring
		}
		ts, err := cn.AppliedThrough(ctx, pid)
		if err != nil {
			// No timestamp source (PD not linked yet): everything so far
			// is lost, whenever it was. The ring resyncs every cursor
			// until the partition's next batch dates the loss.
			ts = deltas.Undated
		}
		s.hub.Reset(pid, ts)
	}
	cn.OnSnapshotInstall(s.hub.Reset)
	// A merged-away donor's group is dropped once its retention ends; its
	// ring, kept until then for a subscriber that missed the merge, goes
	// with it.
	cn.OnPartitionDropped(s.hub.Drop)
	return s
}

// catalogChanged reports whether e is a topology event after which e.PID
// holds rows whose names a split or merge wrote into its catalog: the
// acceptor of a merge, and the child of a split.
func catalogChanged(e cluster.ApplyEvent) bool {
	return e.Topology != nil &&
		(e.Topology.Kind == cluster.TopologyMergedFrom || e.Topology.Kind == cluster.TopologyBorn)
}

// reloadCatalog re-reads the catalog of an attached partition whose rows
// just gained names from another partition's. The catalog handle was opened
// when the partition was first served; without this a feature group over
// a carried property would resolve to no name and the rows would vanish.
// A partition not yet attached opens its catalog fresh, after the names.
func (s *Serving) reloadCatalog(e cluster.ApplyEvent) {
	if !catalogChanged(e) {
		return
	}
	s.mu.Lock()
	p := s.parts[e.PID]
	s.mu.Unlock()
	if p == nil {
		return
	}
	if err := p.node.Catalog().Reload(); err != nil {
		log.Printf("server: reload partition %d's catalog: %v", e.PID, err)
	}
}

// deltaBatch converts an apply event for the hub. deltas sits below
// cluster in the import graph, so the conversion lives here; the topology
// kinds are equal value for value (pinned by a test).
func deltaBatch(e cluster.ApplyEvent) deltas.Batch {
	b := deltas.Batch{PID: e.PID, TS: e.TS, Ops: e.Ops, NewestTS: e.NewestTS}
	if t := e.Topology; t != nil {
		b.Topology = &deltas.Topology{Kind: deltas.TopologyKind(t.Kind), Other: t.Other, At: t.At}
	}
	return b
}

var (
	_ sampling.Local       = (*Serving)(nil)
	_ sampling.DeltaSource = (*Serving)(nil)
)

// Hosted lists the partitions this node holds, ascending. A replica moved
// off this node is not held: its group idles here, but it applies nothing.
func (s *Serving) Hosted() []uint32 {
	ps := s.cn.Partitions()
	out := ps[:0:0]
	for _, p := range ps {
		if !s.cn.RemovedFrom(p) {
			out = append(out, p)
		}
	}
	return out
}

// Hosts reports whether this node holds pid, as a voter or a learner.
func (s *Serving) Hosts(pid uint32) bool {
	return s.cn.Hosts(pid) && !s.cn.RemovedFrom(pid)
}

// Range implements sampling.Local: pid's current vertex-id range. A
// partition with no range record yet owns everything it is asked.
func (s *Serving) Range(pid uint32) (kv.VIDRange, bool) {
	r, err := s.cn.Range(pid)
	if err != nil {
		return kv.VIDRange{}, false
	}
	return r, true
}

// Partitions implements sampling.DeltaSource: the partitions with a ring.
func (s *Serving) Partitions() []uint32 { return s.hub.Partitions() }

// Timestamped implements sampling.DeltaSource: only a managed store's
// entries carry a commit timestamp that orders across partitions. An
// unmanaged store's entries carry the log index, which restarts at 1 in a
// partition a split creates, so a cursor carried across a split would
// skip everything until the new group's index caught up.
func (s *Serving) Timestamped() bool { return s.cn.Store().Managed() }

// Ring implements sampling.DeltaSource.
func (s *Serving) Ring(pid uint32) *deltas.Ring { return s.hub.Ring(pid) }

// Wait implements sampling.DeltaSource.
func (s *Serving) Wait(ctx context.Context, cursors map[uint32]uint64) error {
	return s.hub.Wait(ctx, cursors)
}

// SnapshotTS implements sampling.DeltaSource: the served node's current
// snapshot timestamp, 0 before one is built.
func (s *Serving) SnapshotTS(pid uint32) uint64 {
	s.mu.Lock()
	p := s.parts[pid]
	s.mu.Unlock()
	if p == nil {
		return 0
	}
	return p.node.SnapshotTS()
}

// PropID implements sampling.DeltaSource: a feature group is named by its
// property. The catalog looks a miss up in the store (a name that came down
// the log with its rows, or was carried by a split or merge, is there
// before this handle knows it) and then, in a cluster, in PD's registry,
// whose own negative cache bounds what a group nobody creates costs. An
// error is the catalog failing to open or the registry failing to answer,
// never a missing name.
func (s *Serving) PropID(pid uint32, name string) (uint16, bool, error) {
	cat, err := catalog.Open(s.cn.Store(), pid)
	if err != nil {
		return 0, false, err
	}
	return cat.PropIDErr(name)
}

// PropName implements sampling.DeltaSource: "" when nothing names the
// property; an error when the registry could not be asked.
func (s *Serving) PropName(pid uint32, id uint16) (string, error) {
	cat, err := catalog.Open(s.cn.Store(), pid)
	if err != nil {
		return "", err
	}
	return cat.PropNameErr(id)
}

// RefreshCatalog implements sampling.DeltaSource: re-read pid's names from
// the store now. A feature entry whose property the handle cannot name is
// proof that a name has reached the store since the handle last looked.
func (s *Serving) RefreshCatalog(pid uint32) error { return catalog.Refresh(s.cn.Store(), pid) }

// Partition returns the served node for pid, attaching it on first use.
func (s *Serving) Partition(pid uint32) (*Node, error) {
	p, err := s.partition(pid)
	if err != nil {
		return nil, err
	}
	return p.node, nil
}

func (s *Serving) partition(pid uint32) (*servedPartition, error) {
	if !s.Hosts(pid) {
		return nil, fmt.Errorf("server: partition %d is not hosted here", pid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.parts[pid]; ok {
		return p, nil
	}
	n, err := Attach(s.cn.Store(), pid, 0)
	if err != nil {
		return nil, err
	}
	p := &servedPartition{node: n, building: make(buildLock, 1)}
	s.parts[pid] = p
	return p, nil
}

// readTS picks the timestamp a rebuild reads at: PD's on a managed store
// with a control plane, 0 (latest) otherwise.
func (s *Serving) readTS(ctx context.Context) (uint64, error) {
	if s.pc == nil || !s.cn.Store().Managed() {
		return 0, nil
	}
	return s.pc.Timestamp(ctx)
}

// rebuild builds pid's Ring at a fresh timestamp. Caller holds p.building.
func (s *Serving) rebuild(ctx context.Context, p *servedPartition) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	// The snapshot claims everything at or below ts, and a consumer skips
	// the deltas it covers: a write stamped below ts but not yet applied
	// here would be in neither. Settle waits it out.
	if ts != 0 {
		if err := s.cn.Settle(ctx, p.node.PID(), ts); err != nil {
			return err
		}
	}
	if err := p.node.RebuildSnapshotAt(ctx, ts); err != nil {
		return err
	}
	if err := s.buildGroups(ctx, p); err != nil {
		return err
	}
	p.lastBuild = time.Now()
	p.built.Store(true)
	return nil
}

// ensureSnapshot builds pid's Ring if it has none.
func (s *Serving) ensureSnapshot(ctx context.Context, pid uint32) (*Node, error) {
	p, err := s.partition(pid)
	if err != nil {
		return nil, err
	}
	if p.built.Load() {
		return p.node, nil
	}
	if _, err := s.detached(ctx, p, "ensure", func(bctx context.Context) (uint64, error) {
		if p.built.Load() {
			return 0, nil
		}
		return 0, s.rebuild(bctx, p)
	}); err != nil {
		return nil, err
	}
	return p.node, nil
}

// flight is one detached build; done closes when it finishes.
type flight struct {
	done chan struct{}
	ts   uint64
	err  error
}

// detached runs fn under p's build lock on its own goroutine, bounded by
// the Serving's life rather than ctx, and waits for it with ctx. A build
// must outlive the call that starts it: every RPC is capped at
// rpc.MaxDeadline (30 s), and a large partition (ogbn-products: about
// 1.5 min) takes longer than that to build. Cancelled with its caller, it
// would never finish, and every retry would start over. A caller that
// gives up gets ctx's error; the build goes on.
//
// One flight per kind per partition: a caller finding one queued or
// running waits on it instead of queuing its own, so callers retrying
// through a slow or stuck build cost nothing, and their result is that
// build's.
func (s *Serving) detached(ctx context.Context, p *servedPartition, kind string,
	fn func(context.Context) (uint64, error)) (uint64, error) {
	s.mu.Lock()
	if p.flights == nil {
		p.flights = map[string]*flight{}
	}
	f := p.flights[kind]
	if f == nil {
		f = &flight{done: make(chan struct{})}
		p.flights[kind] = f
		go func() {
			defer close(f.done)
			defer func() {
				s.mu.Lock()
				delete(p.flights, kind)
				s.mu.Unlock()
			}()
			if err := p.building.lock(s.life); err != nil {
				f.err = err
				return
			}
			defer p.building.unlock()
			if err := s.life.Err(); err != nil { // the lock won a race with Close
				f.err = err
				return
			}
			f.ts, f.err = fn(s.life)
		}()
	}
	s.mu.Unlock()
	select {
	case <-f.done:
		return f.ts, f.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Open implements sampling.Local: a sampler over pid's current snapshot.
func (s *Serving) Open(ctx context.Context, pid uint32, etypes []uint16) (sampling.LocalSampler, uint64, error) {
	n, err := s.ensureSnapshot(ctx, pid)
	if err != nil {
		return nil, 0, err
	}
	smp, _, err := n.OpenSampler(etypes, s.opts.MaxPinnedRuns)
	if err != nil {
		return nil, 0, err
	}
	return smp, n.SnapshotTS(), nil
}

// Refresh rebuilds pid's Ring at a fresh timestamp, no more often than
// MinRebuildInterval; inside the interval it reports the current
// timestamp and an error saying when the next is allowed.
func (s *Serving) Refresh(ctx context.Context, pid uint32) (uint64, error) {
	p, err := s.partition(pid)
	if err != nil {
		return 0, err
	}
	ts, err := s.detached(ctx, p, "refresh", func(bctx context.Context) (uint64, error) {
		if since := time.Since(p.lastBuild); !p.lastBuild.IsZero() && since < s.opts.MinRebuildInterval {
			return p.node.SnapshotTS(), fmt.Errorf("%w: partition %d was rebuilt %s ago; next allowed in %s",
				sampling.ErrRefreshTooSoon, pid, since.Round(time.Millisecond),
				(s.opts.MinRebuildInterval - since).Round(time.Millisecond))
		}
		if err := s.rebuild(bctx, p); err != nil {
			return 0, err
		}
		return p.node.SnapshotTS(), nil
	})
	if err != nil && ctx.Err() != nil {
		return 0, err
	}
	return ts, err
}

// Close closes every attached node and removes its group files: they are
// derived from the store and rebuilt on the next open. The store belongs
// to the cluster node and stays open.
func (s *Serving) Close() {
	// Detached builds end (rebuild is ctx-aware) and are waited for, so
	// none touches a closed node. Waited for OUTSIDE mu: a build takes mu.
	// The build locks stay held: nothing builds on a closed Serving.
	s.stop()
	s.mu.Lock()
	parts := make([]*servedPartition, 0, len(s.parts))
	for _, p := range s.parts {
		parts = append(parts, p)
	}
	s.mu.Unlock()
	for _, p := range parts {
		_ = p.building.lock(context.Background())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for pid, p := range s.parts {
		for _, g := range p.groups {
			_ = g.Close()
			_ = os.Remove(g.Path())
		}
		_ = p.node.Close()
		delete(s.parts, pid)
	}
}
