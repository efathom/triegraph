//go:build gate

package clustertest

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
	"triegraph/internal/rpc"
)

// The size gate: a partition is moved onto a new store by one streamed
// copy, at the production chunk and batch sizes, once at a base size (1 GiB,
// or SNAPSHOT_GATE_BASE_MIB) and once at SNAPSHOT_GATE_GIB GiB, and the test
// records how long each phase took and how much memory and disk the move
// used. It is behind the gate build tag and the variable because a 4 GiB
// run takes many minutes and as much disk as the partition times six.
//
//	SNAPSHOT_GATE_GIB=4 GOMAXPROCS=4 nohup caffeinate -dims go test -tags gate -v \
//	    -run TestSnapshotGate -timeout 3h ./test/cluster/ > gate.log 2>&1
//
// The bound is the spec's: memory stays bounded on both sides and does not
// grow with partition size. So the gate compares the two moves, allowing
// gateSlack between them: the process's physical footprint by its rise
// above idle, and the Go heap's live bytes by their peak. The heap in use
// is logged too, but not judged: it counts garbage not yet collected, so it
// moves with when the collector ran, and the live heap is the same figure
// net of that garbage. Badger's caches and write buffers fill as a move reads and writes
// a partition; they are held to the sizes the stores are configured with,
// and checked against them separately.
//
// Every node runs in this one process, so the memory measured is the
// whole process's, sender and receiver together. The data stores are sized
// small (gateStore), so that caches filling to their bound do not hide
// memory that grows with the data, and so that the process stays within
// gateCeiling on a laptop: a run that passes it stops at once.
const (
	gateSlack = 256 << 20
	// gateCeiling is the most footprint the test process may take, and
	// gateHeapLimit the Go heap's soft limit under it, which makes the
	// collector free the fill's garbage before it piles up.
	gateCeiling   = 4 << 30
	gateHeapLimit = 3 << 30
	// gateWait bounds each long wait of the gate: the fill, the move and
	// the convergence check. A 4 GiB move that has not finished in an
	// hour has stalled.
	gateWait = time.Hour
	// gateWriters is how many writers fill the partition at once. One
	// writer waits a raft round trip per entry; several keep the log full.
	// More than four pile entries up faster than the followers apply them,
	// and the process past gateCeiling.
	gateWriters = 4
	// gateValueBytes keeps each value below the store's 1 KiB value-log
	// threshold, so the rows live in the LSM tables, where kv.PartitionSize
	// counts them; a larger value goes to the value log, which it does not
	// count. Most of a graph's values are this small or smaller.
	gateValueBytes = 900
	// gateRowsAtATime makes an entry of about 450 KiB, under raft's 1 MiB
	// message size.
	gateRowsAtATime = 512
	// gateSpare is the store the replica is moved onto (WithSpareNode).
	gateSpare = 4
)

// gateStore is every node's data store in the gate: a 64 MiB block cache,
// 16 MiB memtables, two of them before a stall, and two compactors.
// gateRaftStore is its raft log's store, alike but for the compactors,
// which raftdb leaves at Badger's default: its memtables fill with whole
// raft entries during the fill, and flushing 64 MiB of them on four nodes
// at once took the process past gateCeiling.
var (
	gateStore     = kv.Options{BlockCacheSize: 64 << 20, MemTableSize: 16 << 20, NumMemtables: 2, NumCompactors: 2}
	gateRaftStore = raftdb.Sizes{BlockCacheSize: 64 << 20, MemTableSize: 16 << 20, NumMemtables: 2}
)

// gateMove is what one move measured.
type gateMove struct {
	mib                    int
	idleFoot, peakFoot     uint64
	idleHeap, peakHeap     uint64
	idleLive, peakLive     uint64
	idleRSS, peakRSS       uint64
	copyBytes              uint64
	installed, caughtUp    time.Duration
	timings                string
	blockCache, blockLimit uint64
	memtables, memLimit    uint64
	maxL0, l0Stall         int
	dirs                   map[string]uint64
}

func (m gateMove) footDelta() uint64 { return m.peakFoot - min(m.peakFoot, m.idleFoot) }
func (m gateMove) heapDelta() uint64 { return m.peakHeap - min(m.peakHeap, m.idleHeap) }
func (m gateMove) liveDelta() uint64 { return m.peakLive - min(m.peakLive, m.idleLive) }

func TestSnapshotGate(t *testing.T) {
	env := os.Getenv("SNAPSHOT_GATE_GIB")
	if env == "" {
		t.Skip("SNAPSHOT_GATE_GIB is not set; the size gate runs only when asked")
	}
	gib, err := strconv.Atoi(env)
	if err != nil || gib < 1 {
		t.Fatalf("SNAPSHOT_GATE_GIB=%q: want a whole number of GiB, at least 1", env)
	}
	base := 1024
	if b := os.Getenv("SNAPSHOT_GATE_BASE_MIB"); b != "" {
		if base, err = strconv.Atoi(b); err != nil || base < 1 || base > gib<<10 {
			t.Fatalf("SNAPSHOT_GATE_BASE_MIB=%q: want a whole number of MiB, at least 1 and at most the gate's size", b)
		}
	}
	sizes := []int{base}
	if gib<<10 > base {
		sizes = append(sizes, gib<<10)
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(gateHeapLimit))
	stopWatch := watchFootprint()
	defer stopWatch()

	var moves []gateMove
	for _, size := range sizes {
		// Each size has a cluster of its own, whose directories are removed
		// when its subtest ends, so the second does not start beside the
		// first's data.
		if !t.Run(fmt.Sprintf("%dMiB", size), func(t *testing.T) { moves = append(moves, moveOnce(t, size)) }) {
			t.FailNow()
		}
	}
	for _, m := range moves {
		t.Logf("%d MiB: copy %s; build, transfer and install: %s; installed %v and caught up %v after the operator",
			m.mib, mib(m.copyBytes), m.timings, m.installed.Round(time.Second), m.caughtUp.Round(time.Second))
		t.Logf("%d MiB: footprint idle %s, peak %s, delta %s; live heap idle %s, peak %s, delta %s; "+
			"heap in use idle %s, peak %s, delta %s; ps RSS idle %s, peak %s",
			m.mib, mib(m.idleFoot), mib(m.peakFoot), mib(m.footDelta()), mib(m.idleLive), mib(m.peakLive), mib(m.liveDelta()),
			mib(m.idleHeap), mib(m.peakHeap), mib(m.heapDelta()), mib(m.idleRSS), mib(m.peakRSS))
		t.Logf("%d MiB: block cache peak %s of %s on the busiest store; memtables peak %s of at most %s across all stores; "+
			"receiver's level 0 peak %d tables, stall at %d; snapshots/ peak %v",
			m.mib, mib(m.blockCache), mib(m.blockLimit), mib(m.memtables), mib(m.memLimit), m.maxL0, m.l0Stall, m.dirs)
	}
	if len(moves) < 2 {
		return
	}
	small, large := moves[0], moves[len(moves)-1]
	if large.footDelta() > small.footDelta()+gateSlack {
		t.Errorf("the footprint grew %s moving %d MiB and %s moving %d MiB: more than %s apart, so memory grows with the partition",
			mib(large.footDelta()), large.mib, mib(small.footDelta()), small.mib, mib(gateSlack))
	}
	// The live heap is judged by its peak, not its rise above idle: the idle
	// live heap of two clusters alike varied by hundreds of MiB (720 and
	// 366 in the recorded run), what Badger happened to keep from its last
	// writes, and a rise measured from a low floor looked like growth while
	// the heap the larger move ran in was no larger.
	if large.peakLive > small.peakLive+gateSlack {
		t.Errorf("the live heap peaked at %s moving %d MiB and %s moving %d MiB: more than %s apart, so memory grows with the partition",
			mib(large.peakLive), large.mib, mib(small.peakLive), small.mib, mib(gateSlack))
	}
}

// watchFootprint stops the process the moment its footprint passes
// gateCeiling. The gate runs on a developer's machine, and a test that
// takes its memory slows everything else on it; exiting skips the test's
// cleanup, which leaves its directories under the temp dir to remove by
// hand, and that is the lesser harm.
func watchFootprint() (stop func()) {
	done := make(chan struct{})
	diag := os.Getenv("GATE_DIAG") != ""
	var peakSeen uint64
	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
			}
			f, err := physFootprint()
			if diag {
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				log.Printf("gate: watch: footprint %s, heap in use %s, held from the OS %s",
					mib(f), mib(ms.HeapInuse), mib(ms.Sys-ms.HeapReleased))
				if f > peakSeen+(256<<20) {
					peakSeen = f
					if out, err := os.Create(os.Getenv("GATE_DIAG") + ".watch"); err == nil {
						_ = pprof.WriteHeapProfile(out)
						_ = out.Close()
					}
				}
			}
			if err == nil && f > gateCeiling {
				fmt.Fprintf(os.Stderr, "gate: the process's footprint is %s, over the %s ceiling; stopping\n", mib(f), mib(gateCeiling))
				os.Exit(3)
			}
		}
	}()
	return func() { close(done) }
}

// moveOnce grows partition 1 of a new cluster to size MiB, brings the
// cluster to a steady state, moves a replica onto a spare store and
// measures the move.
func moveOnce(t *testing.T, size int) gateMove {
	want := uint64(size) << 20
	// What an earlier size's cluster left on the heap goes back first, so
	// that this one's fill starts from the floor.
	runtime.GC()
	debug.FreeOSMemory()
	logs := captureCopyLogs(t)
	// No WithSnapshotSizes: the copy is cut at snapfile's production chunk
	// and batch sizes, which is what the gate is about.
	c := Start(t, 3, 1, WithManagedStore(), WithSpareNode(), WithDataStore(gateStore, gateRaftStore))
	ids := []uint64{1, 2, 3, gateSpare}

	began := time.Now()
	rows := growPartition(t, c, 1, want)
	t.Logf("wrote %d rows, %d MiB of values, in %v", rows, size, time.Since(began).Round(time.Second))
	lead := c.Leader(1)
	leadID := lead.ID()
	waitFor(t, gateWait, "every voter to apply the fill", func() bool {
		at := c.AppliedIndex(t, leadID, 1)
		for _, id := range []uint64{1, 2, 3} {
			if c.AppliedIndex(t, id, 1) < at {
				return false
			}
		}
		return true
	})
	// PartitionSize sums the partition's flushed tables, so it lags the
	// fill by a memtable and its flush.
	var measured uint64
	waitFor(t, 5*time.Minute, fmt.Sprintf("partition 1 to measure at least %d MiB", size), func() bool {
		measured, _ = lead.Store().PartitionSize(1)
		if measured < want {
			time.Sleep(time.Second)
		}
		return measured >= want
	})
	t.Logf("partition 1 on node %d: PartitionSize %s", leadID, mib(measured))

	// The steady state a busy node is in: the sender's block cache full,
	// which one read of the whole partition does, and no compaction due on
	// any store. A cache filling or a compaction finishing during the move
	// would be charged to the copy, and is not its cost.
	began = time.Now()
	if _, _, err := digest(lead, 1); err != nil {
		t.Fatalf("warm node %d's block cache: %v", leadID, err)
	}
	t.Logf("read partition 1 on node %d in %v; its block cache holds %s", leadID,
		time.Since(began).Round(time.Second), mib(lead.Store().MemoryStats().BlockCacheBytes))
	settle(t, c, ids)
	// The fill leaves gigabytes of garbage, and pages the runtime has freed
	// but not returned; collected and returned first, the idle level is
	// what the cluster holds, not what the fill left behind.
	runtime.GC()
	debug.FreeOSMemory()
	idleFoot, idleRSS, idleHeap, idleLive := idleMemory(t)
	t.Logf("idle: footprint %s, live heap %s, heap in use %s, ps RSS %s", mib(idleFoot), mib(idleLive), mib(idleHeap), mib(idleRSS))
	logRegions(t, "idle")

	source := follower(t, c, 1, 0)
	s := startSampling(t, c, ids, fmt.Sprintf("%dmib", size))
	confVer, err := lead.ConfVer(1)
	if err != nil {
		t.Fatal(err)
	}
	moved := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), gateWait)
	defer cancel()
	if err := lead.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_MOVE_REPLICA, PartitionId: 1, Source: source, Target: gateSpare, ConfVer: confVer,
	}); err != nil {
		t.Fatalf("move partition 1 from %d to %d: %v", source, gateSpare, err)
	}
	waitFor(t, gateWait, "the new replica to install its copy", func() bool {
		return c.Node(gateSpare).CopyStats().Installed > 0
	})
	installed := time.Since(moved)
	waitFor(t, gateWait, "the new replica to catch up", func() bool {
		at, err := c.Node(gateSpare).AppliedIndex(1)
		return err == nil && at >= c.AppliedIndex(t, c.LeaderID(1), 1)
	})
	caughtUp := time.Since(moved)
	logRegions(t, "after the move")
	// The sampling ends before the digests, which read the whole partition
	// on every replica and are the test's work, not the move's.
	peak := s.stop()

	voters := []uint64{}
	for _, id := range ids {
		if id != source {
			voters = append(voters, id)
		}
	}
	gateConverged(t, c, 1, voters)
	got, err := c.Leader(1).Voters(1)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, voters) {
		t.Errorf("voters after the move = %v, want %v", got, voters)
	}

	sender := c.LeaderID(1)
	m := gateMove{
		mib: size, idleFoot: idleFoot, peakFoot: peak.foot, idleHeap: idleHeap, peakHeap: peak.heap,
		idleLive: idleLive, peakLive: peak.live,
		idleRSS: idleRSS, peakRSS: peak.rss, copyBytes: logs.sentBytes(), installed: installed, caughtUp: caughtUp,
		timings: logs.summary(), memtables: peak.memtables, maxL0: peak.l0, dirs: map[string]uint64{},
	}
	for _, id := range ids {
		st := c.Node(id).Store().MemoryStats()
		m.blockLimit, m.l0Stall = st.BlockCacheLimit, st.L0Stall
		m.blockCache = max(m.blockCache, peak.cache[id])
		if peak.cache[id] > st.BlockCacheLimit {
			t.Errorf("node %d's block cache peaked at %s, over its configured %s", id, mib(peak.cache[id]), mib(st.BlockCacheLimit))
		}
		// Each node opens two Badger stores, its data and its raft log. A
		// store holds at most its NumMemtables full memtables and the one
		// being written.
		m.memLimit += uint64(st.NumMemtables+1)*st.MemTableArena +
			uint64(gateRaftStore.NumMemtables+1)*kv.MemTableArena(gateRaftStore.MemTableSize)
		role := fmt.Sprintf("node %d", id)
		switch id {
		case sender:
			role += " (sender)"
		case gateSpare:
			role += " (receiver)"
		}
		m.dirs[role] = peak.dir[id]
	}
	if m.memtables > m.memLimit {
		t.Errorf("memtables peaked at %s across all stores, over the %s they are configured to hold at most",
			mib(m.memtables), mib(m.memLimit))
	}
	if m.copyBytes < want {
		t.Errorf("the copy sent was %s, less than the %d MiB the gate asks for", mib(m.copyBytes), size)
	}
	t.Logf("moved partition 1 (%d MiB) from node %d to node %d; node %d built and sent the copy: %s",
		size, source, gateSpare, sender, m.timings)
	t.Logf("footprint delta %s, live heap delta %s, heap in use delta %s", mib(m.footDelta()), mib(m.liveDelta()), mib(m.heapDelta()))
	return m
}

// settle waits until no store of the listed nodes has a compaction due,
// for ten seconds running, so the move starts with every LSM tree at rest.
// A store whose compactions never come to rest in ten minutes is logged,
// not failed: Badger may leave a level just over its target for a while,
// and that is a measurement's noise, not the copy's fault.
func settle(t *testing.T, c *Cluster, ids []uint64) {
	t.Helper()
	began := time.Now()
	quiet := 0
	for quiet < 10 {
		if time.Since(began) > 10*time.Minute {
			t.Logf("compactions did not come to rest in %v; measuring anyway", time.Since(began).Round(time.Second))
			return
		}
		time.Sleep(time.Second)
		quiet++
		for _, id := range ids {
			if c.Node(id).Store().MemoryStats().CompactionDue {
				quiet = 0
			}
		}
	}
	t.Logf("compactions at rest after %v", time.Since(began).Round(time.Second))
}

// idleMemory is the process's footprint, ps RSS and Go heap in use before
// the move: the mean of ten readings a second apart, so that one reading
// taken at a GC's high point does not set the level. Each heap reading is
// taken as the sampling takes it, after a forced collection under
// GATE_DIAG, so idle and peak are alike.
func idleMemory(t *testing.T) (foot, rss, heap, live uint64) {
	t.Helper()
	const n = 10
	for range n {
		if os.Getenv("GATE_DIAG") != "" {
			runtime.GC()
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		f, err := physFootprint()
		if err != nil {
			t.Fatalf("read the process's footprint: %v", err)
		}
		r, err := processRSS()
		if err != nil {
			t.Fatalf("read the process's RSS: %v", err)
		}
		foot, rss, heap, live = foot+f, rss+r, heap+ms.HeapInuse, live+liveHeap()
		time.Sleep(time.Second)
	}
	return foot / n, rss / n, heap / n, live / n
}

// peaks is the highest of each reading the sampling took.
type peaks struct {
	foot, rss, heap, live, memtables uint64
	l0                               int
	cache, dir                       map[uint64]uint64
}

type gateSampler struct {
	done  chan struct{}
	ended sync.WaitGroup
	mu    sync.Mutex
	peak  peaks
}

// startSampling reads, every second until stopped, the process's footprint
// and RSS, the Go heap in use and live, the memory Badger's memtables hold, and for
// each listed node the bytes in its copy directory, its data store's block
// cache and, for the receiver, its level 0, and keeps the highest of each.
//
// With GATE_DIAG set to a file path, each reading is taken just after a
// forced collection, so the heap figure is what is live rather than what
// the collector has yet to free, each reading is logged, and a heap profile
// is written to that path, suffixed with the move's size, whenever the live
// heap passes its peak by 256 MiB. The profile names what holds the memory
// at its highest; the forced collections change the run, which is why they
// are not the default.
func startSampling(t *testing.T, c *Cluster, ids []uint64, label string) *gateSampler {
	t.Helper()
	s := &gateSampler{done: make(chan struct{}), peak: peaks{cache: map[uint64]uint64{}, dir: map[uint64]uint64{}}}
	// Read once, here: the harness's node map is not safe to read from
	// another goroutine while the test may change it.
	nodes := map[uint64]*kv.Store{}
	dirs := map[uint64]string{}
	for _, id := range ids {
		nodes[id] = c.Node(id).Store()
		dirs[id] = c.cfgs[id].SnapshotDir
		if dirs[id] == "" {
			dirs[id] = filepath.Join(c.cfgs[id].DataDir, "snapshots")
		}
	}
	diag := os.Getenv("GATE_DIAG")
	sample := func() {
		if diag != "" {
			runtime.GC()
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		foot, ferr := physFootprint()
		rss, rerr := processRSS()
		mem := memtableBytes()
		s.mu.Lock()
		defer s.mu.Unlock()
		if ferr == nil {
			s.peak.foot = max(s.peak.foot, foot)
		}
		if rerr == nil {
			s.peak.rss = max(s.peak.rss, rss)
		}
		s.peak.memtables = max(s.peak.memtables, mem)
		var l0 int
		for id, st := range nodes {
			mst := st.MemoryStats()
			s.peak.cache[id] = max(s.peak.cache[id], mst.BlockCacheBytes)
			if id == gateSpare {
				l0 = mst.L0Tables
				s.peak.l0 = max(s.peak.l0, l0)
			}
			s.peak.dir[id] = max(s.peak.dir[id], dirBytes(dirs[id]))
		}
		if diag != "" {
			log.Printf("gate: footprint %s, rss %s, heap in use %s, memtables %s, receiver level 0 %d tables",
				mib(foot), mib(rss), mib(ms.HeapInuse), mib(mem), l0)
			if ms.HeapInuse > s.peak.heap+(256<<20) {
				if f, err := os.Create(diag + "." + label); err == nil {
					_ = pprof.WriteHeapProfile(f)
					_ = f.Close()
				}
			}
		}
		s.peak.heap = max(s.peak.heap, ms.HeapInuse)
		s.peak.live = max(s.peak.live, liveHeap())
	}
	sample()
	s.ended.Add(1)
	go func() {
		defer s.ended.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-s.done:
				return
			case <-tick.C:
				sample()
			}
		}
	}()
	t.Cleanup(func() { s.stop() })
	return s
}

// stop ends the sampling and returns the peaks.
func (s *gateSampler) stop() peaks {
	select {
	case <-s.done:
	default:
		close(s.done)
	}
	s.ended.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peak
}

// liveHeap is the heap the last collection found live: the heap in use
// without the garbage made since.
func liveHeap() uint64 {
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return sample[0].Value.Uint64()
}

// memtableBytes is the heap Badger's memtables hold, every store's
// together, read from the runtime's heap profile: an arena is allocated
// whole when its memtable opens, by skl.newArena. Badger reports no count of
// its memtables, so the profile is the one place to read them. The profile
// is as of the last collection, and samples allocations; each record is
// scaled up as pprof scales it.
func memtableBytes() uint64 {
	n, _ := runtime.MemProfile(nil, false)
	recs := make([]runtime.MemProfileRecord, n+64)
	n, ok := runtime.MemProfile(recs, false)
	if !ok {
		return 0
	}
	rate := float64(runtime.MemProfileRate)
	var total float64
	for _, r := range recs[:n] {
		objs, inuse := r.InUseObjects(), r.InUseBytes()
		if objs == 0 || !allocatedBy(r.Stack(), "badger/v4/skl.newArena") {
			continue
		}
		size := float64(inuse) / float64(objs)
		total += float64(inuse) / (1 - math.Exp(-size/rate))
	}
	return uint64(total)
}

// allocatedBy reports whether a profiled allocation's stack passes through
// a function whose name ends with fn, inlined frames included.
func allocatedBy(stack []uintptr, fn string) bool {
	frames := runtime.CallersFrames(stack)
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

// growPartition writes at least size bytes of incompressible vertex
// properties into partition pid, gateWriters writers at once, each entry
// gateRowsAtATime rows of gateValueBytes. It returns how many rows it wrote.
func growPartition(t *testing.T, c *Cluster, pid uint32, size uint64) int {
	t.Helper()
	rows := int((size + gateValueBytes - 1) / gateValueBytes)
	ctx, cancel := context.WithTimeout(context.Background(), gateWait)
	defer cancel()
	var next atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, gateWriters)
	for range gateWriters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(gateRowsAtATime)) - gateRowsAtATime
				if i >= rows {
					return
				}
				vals := make([][]byte, 0, gateRowsAtATime)
				for j := i; j < min(i+gateRowsAtATime, rows); j++ {
					v := make([]byte, gateValueBytes)
					_, _ = rand.Read(v)
					vals = append(vals, v)
				}
				err := retryOnLeader(ctx, c, pid, func(x *kv.Txn) error {
					for k, v := range vals {
						vid := rowVID(i + k)
						if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
							return err
						}
						if err := x.Set(kv.VertexPropKey(pid, vid, 1), v); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					errs <- fmt.Errorf("rows %d..: %w", i, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("fill partition %d: %v", pid, err)
	}
	return rows
}

// gateConverged checks that every listed node holds the same bytes for pid.
// It is waitConverged without that helper's three-minute bound: hashing a
// partition of several GiB on each replica takes a while of its own.
func gateConverged(t *testing.T, c *Cluster, pid uint32, ids []uint64) {
	t.Helper()
	deadline := time.Now().Add(gateWait)
	for {
		want := c.AppliedIndex(t, c.LeaderID(pid), pid)
		sums := map[string][]uint64{}
		var rows int
		last := ""
		for _, id := range ids {
			n := c.Node(id)
			if at, err := n.AppliedIndex(pid); err != nil || at < want {
				last = fmt.Sprintf("node %d has applied %d of %d (%v)", id, at, want, err)
				break
			}
			sum, r, err := digest(n, pid)
			if err != nil {
				last = fmt.Sprintf("node %d: %v", id, err)
				break
			}
			sums[sum] = append(sums[sum], id)
			rows = r
		}
		if last == "" && len(sums) == 1 {
			t.Logf("partition %d: nodes %v converged on %d rows", pid, ids, rows)
			return
		}
		if last == "" {
			last = fmt.Sprintf("the nodes hold different bytes: %v", sums)
		}
		if time.Now().After(deadline) {
			t.Fatalf("partition %d: nodes %v did not converge within %v: %s", pid, ids, gateWait, last)
		}
		time.Sleep(time.Second)
	}
}

// processRSS reads this process's resident size from ps, which works on
// macOS, where there is no /proc, and on Linux alike. ps reports KiB.
func processRSS() (uint64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0, err
	}
	kib, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	return kib << 10, err
}

// logRegions logs what the process's resident memory is made of, from
// macOS's vmmap: the Go heap and Badger's manual allocations are anonymous
// memory (VM_ALLOCATE), and Badger's memory-mapped tables and value logs
// are mapped files, whose resident pages are clean file cache the kernel
// can drop, yet ps counts them in RSS. Where vmmap is missing it logs
// nothing.
func logRegions(t *testing.T, when string) {
	t.Helper()
	out, err := exec.Command("vmmap", "-summary", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(out), "\n") {
		for _, region := range []string{"REGION TYPE", "VM_ALLOCATE ", "mapped file ", "TOTAL "} {
			if strings.HasPrefix(line, region) {
				t.Logf("%s: %s", when, strings.TrimSpace(line))
			}
		}
	}
}

// dirBytes sums the sizes of the files in dir. A file removed between the
// listing and its stat is not counted, and a missing dir holds nothing.
func dirBytes(dir string) uint64 {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var n uint64
	for _, e := range entries {
		if info, err := e.Info(); err == nil && !info.IsDir() {
			n += uint64(info.Size())
		}
	}
	return n
}

func mib(n uint64) string { return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20)) }

// copyLogs reads the lines the nodes log as a copy is built, sent and
// installed, which carry how long each phase took. Every node logs through
// the one standard logger, so the lines are caught there and passed on.
type copyLogs struct {
	mu      sync.Mutex
	partial []byte
	built   []string
	sent    []string
	inst    []string
	bytes   uint64
}

var (
	builtLine     = regexp.MustCompile(`raftx: partition \d+: copy at \d+ built in (\S+)`)
	sentLine      = regexp.MustCompile(`rpc: copy (\S+) sent to node (\d+): (\d+) bytes, from offset (\d+), in (\S+)`)
	installedLine = regexp.MustCompile(`cluster: partition \d+: installed copy (\S+), (\d+) bytes in (\d+) batches, in (\S+), (\S+) of it waiting for compaction`)
)

func captureCopyLogs(t *testing.T) *copyLogs {
	t.Helper()
	l := &copyLogs{}
	log.SetOutput(io.MultiWriter(os.Stderr, l))
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return l
}

func (l *copyLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.partial = append(l.partial, p...)
	for {
		i := bytes.IndexByte(l.partial, '\n')
		if i < 0 {
			break
		}
		line := string(l.partial[:i])
		l.partial = l.partial[i+1:]
		if m := builtLine.FindStringSubmatch(line); m != nil {
			l.built = append(l.built, m[1])
		}
		if m := sentLine.FindStringSubmatch(line); m != nil {
			l.sent = append(l.sent, fmt.Sprintf("%s to node %s, %s bytes from offset %s, in %s", m[1], m[2], m[3], m[4], m[5]))
			if b, err := strconv.ParseUint(m[3], 10, 64); err == nil {
				l.bytes = max(l.bytes, b)
			}
		}
		if m := installedLine.FindStringSubmatch(line); m != nil {
			l.inst = append(l.inst, fmt.Sprintf("%s, %s bytes in %s batches, in %s, %s of it waiting for compaction", m[1], m[2], m[3], m[4], m[5]))
		}
	}
	return len(p), nil
}

// sentBytes is the size of the largest copy sent.
func (l *copyLogs) sentBytes() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bytes
}

func (l *copyLogs) summary() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return fmt.Sprintf("built in %v; sent %v; installed %v", l.built, l.sent, l.inst)
}
