//go:build gate

package clustertest

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// The size gate: a partition of SNAPSHOT_GATE_GIB GiB is moved onto a new
// store by one streamed copy, at the production chunk and batch sizes, and
// the test records how long each phase took and how much memory and disk
// the move used. It is behind the gate build tag and the variable because a
// 4 GiB run takes many minutes and as much disk as the partition times six.
//
//	SNAPSHOT_GATE_GIB=4 nohup caffeinate -dims go test -tags gate -v \
//	    -run TestSnapshotGate -timeout 3h ./test/cluster/ > gate.log 2>&1
//
// Every node runs in this one process, so the memory bound is checked on
// the whole process: its peak resident size during the move may not pass
// its idle size before the move by more than gateRSSBound. That is stricter
// than the spec's bound, which is per node.
const (
	gateRSSBound = 1 << 30
	// gateWait bounds each long wait of the gate: the fill, the move and
	// the convergence check. A 4 GiB move that has not finished in an
	// hour has stalled.
	gateWait = time.Hour
	// gateWriters is how many writers fill the partition at once. One
	// writer waits a raft round trip per entry; several keep the log full.
	gateWriters = 8
	// gateValueBytes keeps each value below the store's 1 KiB value-log
	// threshold, so the rows live in the LSM tables, where kv.PartitionSize
	// counts them; a larger value goes to the value log, which it does not
	// count. Most of a graph's values are this small or smaller.
	gateValueBytes = 900
	// gateRowsAtATime makes an entry of about 450 KiB, under raft's 1 MiB
	// message size.
	gateRowsAtATime = 512
)

func TestSnapshotGate(t *testing.T) {
	env := os.Getenv("SNAPSHOT_GATE_GIB")
	if env == "" {
		t.Skip("SNAPSHOT_GATE_GIB is not set; the size gate runs only when asked")
	}
	gib, err := strconv.Atoi(env)
	if err != nil || gib < 1 {
		t.Fatalf("SNAPSHOT_GATE_GIB=%q: want a whole number of GiB, at least 1", env)
	}
	want := uint64(gib) << 30

	logs := captureCopyLogs(t)
	// No WithSnapshotSizes: the copy is cut at snapfile's production chunk
	// and batch sizes, which is what the gate is about.
	c := Start(t, 3, 1, WithManagedStore(), WithSpareNode())
	const spare = 4

	began := time.Now()
	rows := growPartition(t, c, 1, want)
	t.Logf("wrote %d rows, %d GiB of values, in %v", rows, gib, time.Since(began).Round(time.Second))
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
	var size uint64
	waitFor(t, 5*time.Minute, fmt.Sprintf("partition 1 to measure at least %d GiB", gib), func() bool {
		size, _ = lead.Store().PartitionSize(1)
		if size < want {
			time.Sleep(time.Second)
		}
		return size >= want
	})
	t.Logf("partition 1 on node %d: PartitionSize %s", leadID, mib(size))

	// Settle, then take the idle level: the fill's writers have stopped,
	// but its flushes and compactions take a little longer.
	time.Sleep(30 * time.Second)
	// The fill leaves gigabytes of garbage, and pages the runtime has freed
	// but not returned; collected and returned first, the idle level is
	// what the cluster holds, not what the fill left behind.
	runtime.GC()
	debug.FreeOSMemory()
	idle := idleRSS(t)
	t.Logf("idle: process RSS %s", mib(idle))
	logRegions(t, "idle")

	source := follower(t, c, 1, 0)
	dirs := map[uint64]string{}
	for _, id := range []uint64{1, 2, 3, spare} {
		dirs[id] = c.cfgs[id].SnapshotDir
		if dirs[id] == "" {
			dirs[id] = filepath.Join(c.cfgs[id].DataDir, "snapshots")
		}
	}
	s := startSampling(t, dirs)
	confVer, err := lead.ConfVer(1)
	if err != nil {
		t.Fatal(err)
	}
	moved := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), gateWait)
	defer cancel()
	if err := lead.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_MOVE_REPLICA, PartitionId: 1, Source: source, Target: spare, ConfVer: confVer,
	}); err != nil {
		t.Fatalf("move partition 1 from %d to %d: %v", source, spare, err)
	}
	waitFor(t, gateWait, "the new replica to install its copy", func() bool {
		return c.Node(spare).CopyStats().Installed > 0
	})
	installed := time.Since(moved)
	waitFor(t, gateWait, "the new replica to catch up", func() bool {
		at, err := c.Node(spare).AppliedIndex(1)
		return err == nil && at >= c.AppliedIndex(t, c.LeaderID(1), 1)
	})
	caughtUp := time.Since(moved)
	logRegions(t, "after the move")
	// The sampling ends before the digests, which read the whole partition
	// on every replica and are the test's work, not the move's.
	peak := s.stop()

	voters := []uint64{}
	for _, id := range []uint64{1, 2, 3, spare} {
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
	t.Logf("moved partition 1 (%d GiB) from node %d to node %d; node %d built and sent the copy", gib, source, spare, sender)
	t.Logf("copy: %s", logs.summary())
	t.Logf("move: installed %v after the operator, caught up %v after it", installed.Round(time.Second), caughtUp.Round(time.Second))
	t.Logf("process RSS: idle %s, peak %s, delta %s (bound %s)", mib(idle), mib(peak.rss), mib(peak.rss-min(peak.rss, idle)), mib(gateRSSBound))
	t.Logf("Go heap in use: peak %s", mib(peak.heap))
	for _, id := range []uint64{1, 2, 3, spare} {
		role := ""
		switch id {
		case sender:
			role = " (sender)"
		case spare:
			role = " (receiver)"
		}
		t.Logf("node %d%s: peak bytes in snapshots/ %s", id, role, mib(peak.dir[id]))
	}

	if logs.sentBytes() < want {
		t.Errorf("the copy sent was %s, less than the %d GiB the gate asks for", mib(logs.sentBytes()), gib)
	}
	if peak.rss > idle+gateRSSBound {
		t.Errorf("process RSS peaked at %s, %s above its idle %s; the bound is %s",
			mib(peak.rss), mib(peak.rss-idle), mib(idle), mib(gateRSSBound))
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

// idleRSS is the process's resident size before the move: the mean of ten
// readings a second apart, so that one reading taken at a GC's high point
// does not set the bound.
func idleRSS(t *testing.T) uint64 {
	t.Helper()
	var sum uint64
	const n = 10
	for range n {
		rss, err := processRSS()
		if err != nil {
			t.Fatalf("read the process's RSS: %v", err)
		}
		sum += rss
		time.Sleep(time.Second)
	}
	return sum / n
}

// peaks is the highest of each reading the sampling took.
type peaks struct {
	rss, heap uint64
	dir       map[uint64]uint64
}

type gateSampler struct {
	done  chan struct{}
	ended sync.WaitGroup
	mu    sync.Mutex
	peak  peaks
}

// startSampling reads, every second until stopped, the process's resident
// size, the Go heap in use and the bytes in each node's copy directory, and
// keeps the highest of each.
//
// With GATE_DIAG set to a file path, each reading is taken just after a
// forced collection, so the heap figure is what is live rather than what
// the collector has yet to free, each reading is logged, and a heap profile
// is written to that path whenever the live heap passes its peak by 256
// MiB. The profile names what holds the memory at its highest; the forced
// collections change the run, which is why they are not the default.
func startSampling(t *testing.T, dirs map[uint64]string) *gateSampler {
	t.Helper()
	s := &gateSampler{done: make(chan struct{}), peak: peaks{dir: map[uint64]uint64{}}}
	diag := os.Getenv("GATE_DIAG")
	sample := func() {
		if diag != "" {
			runtime.GC()
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		rss, err := processRSS()
		s.mu.Lock()
		defer s.mu.Unlock()
		if err == nil {
			s.peak.rss = max(s.peak.rss, rss)
		}
		if diag != "" {
			log.Printf("gate: rss %s, heap in use %s, heap allocated %s, from the OS %s",
				mib(rss), mib(ms.HeapInuse), mib(ms.HeapAlloc), mib(ms.Sys))
			if ms.HeapInuse > s.peak.heap+(256<<20) {
				if f, err := os.Create(diag); err == nil {
					_ = pprof.WriteHeapProfile(f)
					_ = f.Close()
				}
			}
		}
		s.peak.heap = max(s.peak.heap, ms.HeapInuse)
		for id, dir := range dirs {
			s.peak.dir[id] = max(s.peak.dir[id], dirBytes(dir))
		}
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
	installedLine = regexp.MustCompile(`cluster: partition \d+: installed copy (\S+), (\d+) bytes in (\d+) batches, in (\S+)`)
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
			l.inst = append(l.inst, fmt.Sprintf("%s, %s bytes in %s batches, in %s", m[1], m[2], m[3], m[4]))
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
