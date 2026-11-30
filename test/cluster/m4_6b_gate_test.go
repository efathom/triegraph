package clustertest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	osexec "os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/obs"
	"triegraph/internal/pd"
)

// The continual-training gate's graph: gateN vertices on each side of cut,
// edges of one type, and one feature group of gateDims-wide fp32 rows.
const (
	gateN          = 150
	gateDims       = 8
	gateEType      = 3
	gateEdgeOps    = 2000
	gateFeatureOps = 500
	// gateRingBytes is the attached node's delta ring: small enough that a
	// subscriber stalled for a couple of seconds under writes is lapped.
	gateRingBytes = 64 << 10
)

// gateSplitAt cuts partition 2's half of the universe in two.
const gateSplitAt = cut + 1 + gateN/2

// gateEdge is an out-edge as the digest orders it.
type gateEdge struct {
	src, dst uint64
	etype    uint16
}

// gateDigest is the replica's digest (sidecar/triegraph/replica.py's
// docstring is the definition): SHA-256 over the live edges sorted by
// (src, dst, etype), each packed little-endian as u64 u64 u16; and per
// group SHA-256 over the live rows sorted by vid, each vid as u64
// little-endian followed by the row's bytes.
func gateDigest(edges []gateEdge, rows map[uint64][]byte) (string, string) {
	slices.SortFunc(edges, func(a, b gateEdge) int {
		switch {
		case a.src != b.src:
			return cmpU64(a.src, b.src)
		case a.dst != b.dst:
			return cmpU64(a.dst, b.dst)
		default:
			return int(a.etype) - int(b.etype)
		}
	})
	eh := sha256.New()
	var buf [18]byte
	for _, e := range edges {
		binary.LittleEndian.PutUint64(buf[0:], e.src)
		binary.LittleEndian.PutUint64(buf[8:], e.dst)
		binary.LittleEndian.PutUint16(buf[16:], e.etype)
		eh.Write(buf[:])
	}
	vids := make([]uint64, 0, len(rows))
	for v := range rows {
		vids = append(vids, v)
	}
	slices.Sort(vids)
	fh := sha256.New()
	for _, v := range vids {
		binary.LittleEndian.PutUint64(buf[:8], v)
		fh.Write(buf[:8])
		fh.Write(rows[v])
	}
	return hex.EncodeToString(eh.Sum(nil)), hex.EncodeToString(fh.Sum(nil))
}

func cmpU64(a, b uint64) int {
	if a < b {
		return -1
	}
	return 1
}

// gateTruth is the graph at ts, read straight from the store of the node
// holding each partition: every out-edge and every "emb" row.
func gateTruth(t *testing.T, c *SamplingCluster, ts uint64, emb uint16, holders map[uint32]uint64) ([]gateEdge, map[uint64][]byte) {
	t.Helper()
	var edges []gateEdge
	rows := map[uint64][]byte{}
	for pid, node := range holders {
		err := c.Node(node).Store().ViewAt(ts, func(x *kv.Txn) error {
			if err := x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagAdjOut), func(k, _ []byte) error {
				_, _, src, et, dst, _ := kv.ParseAdjKey(k)
				edges = append(edges, gateEdge{src, dst, et})
				return nil
			}); err != nil {
				return err
			}
			return x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagVertexProp), func(k, v []byte) error {
				if len(k) != kv.PropKeyLen || binary.BigEndian.Uint16(k[len(k)-2:]) != emb {
					return nil
				}
				val, err := exec.DecodeValue(v)
				if err != nil {
					return err
				}
				_, _, data, ok := val.AsVector()
				if !ok {
					return fmt.Errorf("vertex prop %x is not a vector", k)
				}
				vid, _ := kv.OwnerVID(k)
				rows[vid] = slices.Clone(data)
				return nil
			})
		})
		if err != nil {
			t.Fatalf("read partition %d at %d on node %d: %v", pid, ts, node, err)
		}
	}
	return edges, rows
}

// replicaOut is what the replica process reports: its digest and the
// events it saw and acted on (and, in the checkpoint, the same counters).
type replicaOut struct {
	Edges        string            `json:"edges"`
	EdgeCount    int               `json:"edge_count"`
	Features     map[string]string `json:"features"`
	FeatureCount map[string]int    `json:"feature_count"`
	Resyncs      int               `json:"resyncs"`
	Redone       int               `json:"resyncs_redone"`
	Topology     [][]any           `json:"topology"`
	Deltas       int               `json:"deltas"`
	Starts       int               `json:"starts"`
	Watermark    uint64            `json:"watermark"`
	ResyncLog    []json.RawMessage `json:"resync_log"`
	OutOfOrder   []json.RawMessage `json:"out_of_order"`
}

// replicaProc runs `python -m triegraph.replica` from the sidecar's venv.
type replicaProc struct {
	t                      *testing.T
	python                 string
	args                   []string
	ckpt, until, out, logf string
	dump                   string
	cmd                    *osexec.Cmd
	done                   chan error
	exited                 *atomic.Bool
}

func (r *replicaProc) start() {
	r.t.Helper()
	logf, err := os.OpenFile(r.logf, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		r.t.Fatal(err)
	}
	cmd := osexec.Command(r.python, append([]string{"-m", "triegraph.replica"}, r.args...)...)
	cmd.Dir = filepath.Join("..", "..", "sidecar")
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.Env = append(os.Environ(), "PYTHONUNBUFFERED=1")
	if err := cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	done, exited := make(chan error, 1), &atomic.Bool{}
	r.cmd, r.done, r.exited = cmd, done, exited
	go func() {
		err := cmd.Wait()
		exited.Store(true)
		_ = logf.Close()
		done <- err
	}()
}

// kill is a crash: SIGKILL, no chance to checkpoint.
func (r *replicaProc) kill() {
	_ = r.cmd.Process.Kill()
	<-r.done
}

func (r *replicaProc) signal(s syscall.Signal) {
	if err := r.cmd.Process.Signal(s); err != nil {
		r.t.Fatalf("signal %v to the replica: %v", s, err)
	}
}

// checkpoint is the replica's last checkpointed counters, nil before its
// first.
func (r *replicaProc) checkpoint() *replicaOut {
	b, err := os.ReadFile(r.ckpt)
	if err != nil {
		return nil
	}
	var ck struct {
		Stats replicaOut `json:"stats"`
	}
	if json.Unmarshal(b, &ck) != nil {
		return nil
	}
	return &ck.Stats
}

func (r *replicaProc) logTail() string {
	b, _ := os.ReadFile(r.logf)
	if len(b) > 6000 {
		b = b[len(b)-6000:]
	}
	return string(b)
}

// awaitCheckpoint waits for the running replica's checkpoint to satisfy cond.
func (r *replicaProc) awaitCheckpoint(what string, timeout time.Duration, cond func(*replicaOut) bool) *replicaOut {
	r.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-r.done:
			r.t.Fatalf("the replica exited (%v) waiting for %s\n%s", err, what, r.logTail())
		default:
		}
		if ck := r.checkpoint(); ck != nil && cond(ck) {
			return ck
		}
		time.Sleep(50 * time.Millisecond)
	}
	r.t.Fatalf("timed out waiting for the replica's %s\n%s", what, r.logTail())
	return nil
}

// explain logs, after a digest mismatch, every key the replica and the
// graph disagree on with the timestamp the replica holds it at.
func (r *replicaProc) explain(t *testing.T, edges []gateEdge, rows map[uint64][]byte) {
	t.Helper()
	f, err := os.Open(r.dump)
	if err != nil {
		t.Logf("no replica state to explain the mismatch: %v", err)
		return
	}
	defer func() { _ = f.Close() }()
	dec := json.NewDecoder(f)
	dec.UseNumber()
	var st struct {
		Edges [][]any            `json:"edges"`
		Rows  map[string][][]any `json:"rows"`
	}
	if err := dec.Decode(&st); err != nil {
		t.Logf("replica state: %v", err)
		return
	}
	num := func(v any) uint64 {
		n, _ := strconv.ParseUint(string(v.(json.Number)), 10, 64)
		return n
	}
	truth := map[gateEdge]bool{}
	for _, e := range edges {
		truth[e] = true
	}
	held := map[gateEdge]bool{}
	for _, e := range st.Edges {
		k := gateEdge{num(e[0]), num(e[1]), uint16(num(e[2]))}
		live, _ := e[3].(bool)
		if live {
			held[k] = true
		}
		if live != truth[k] {
			t.Logf("edge %d->%d: replica live=%v at ts %d, graph live=%v", k.src, k.dst, live, num(e[4]), truth[k])
		}
	}
	for e := range truth {
		if !held[e] {
			t.Logf("edge %d->%d: in the graph, the replica has no record of it", e.src, e.dst)
		}
	}
	for _, rw := range st.Rows["emb"] {
		vid := num(rw[0])
		hexRow, _ := rw[1].(string)
		want, ok := rows[vid]
		if (hexRow != "") != ok || (ok && hexRow != hex.EncodeToString(want)) {
			t.Logf("row %d: replica %q at ts %d, graph %x (present=%v)", vid, hexRow, num(rw[2]), want, ok)
		}
	}
}

// sidecarPython is the interpreter of the sidecar's uv environment: the
// replica runs on it directly, so a signal reaches python and not a uv
// wrapper that would leave it running.
func sidecarPython(t *testing.T) string {
	t.Helper()
	cmd := osexec.Command("uv", "run", "--extra", "test", "python", "-c", "import sys; print(sys.executable)")
	cmd.Dir = filepath.Join("..", "..", "sidecar")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("resolve the sidecar's python: %v", err)
	}
	return strings.TrimSpace(string(out))
}

// gateWorkload is the writers' shared state.
type gateWorkload struct {
	c    *SamplingCluster
	emb  uint16
	logf func(string, ...any)
	// mu orders node lookups against Kill/Restart, which replace the
	// cluster's node map.
	mu sync.RWMutex
	// upper is the partition the writers try first for vids at or above
	// gateSplitAt: 2, or 3 between the split and the merge.
	upper     atomic.Uint32
	edgeOps   atomic.Int64
	featOps   atomic.Int64
	failedOps atomic.Int64
}

func (g *gateWorkload) node(id uint64) *cluster.Node {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.c.Node(id)
}

// candidates are the partitions that may own vid, the likeliest first.
func (g *gateWorkload) candidates(vid uint64) []uint32 {
	switch {
	case vid < cut:
		return []uint32{1}
	case vid < gateSplitAt:
		return []uint32{2}
	case g.upper.Load() == 3:
		return []uint32{3, 2}
	default:
		return []uint32{2, 3}
	}
}

// write runs fn on the partition owning vid, through node id, until it
// commits or the context ends: a refusal because the vid has moved (a
// split or merge underneath) tries the other owner, anything else (the
// node is down, an election) waits and retries.
func (g *gateWorkload) write(ctx context.Context, id, vid uint64, fn func(pid uint32, x *kv.Txn) error) bool {
	began, reported := time.Now(), time.Now()
	for i := 0; ctx.Err() == nil; i++ {
		cands := g.candidates(vid)
		pid := cands[i%len(cands)]
		n := g.node(id)
		if n == nil {
			if time.Since(reported) > 10*time.Second {
				reported = time.Now()
				g.logf("a write of %d through node %d has waited %s for the node", vid, id, time.Since(began).Round(time.Second))
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := n.Write(wctx, pid, func(x *kv.Txn) error { return fn(pid, x) })
		cancel()
		if err == nil {
			return true
		}
		if time.Since(reported) > 10*time.Second {
			reported = time.Now()
			applied, _ := n.AppliedIndex(pid)
			l, _ := n.NewestAppliedTS(pid)
			g.logf("a write of %d through node %d has failed for %s; last, on partition %d (applied %d, L %d): %v",
				vid, id, time.Since(began).Round(time.Second), pid, applied, l, err)
		}
		if !errors.Is(err, cluster.ErrOutOfRange) && !errors.Is(err, cluster.ErrNotHosted) && !pd.IsStaleRoute(err) {
			time.Sleep(20 * time.Millisecond)
		}
	}
	return false
}

func gateUniverse(pid1 bool) (lo, hi uint64) {
	if pid1 {
		return 1, 1 + gateN
	}
	return cut + 1, cut + 1 + gateN
}

func gateRow(rng *rand.Rand) []byte {
	row := make([]float32, gateDims)
	for i := range row {
		row[i] = rng.Float32()
	}
	return exec.EncodeValue(exec.Vector32(row))
}

// one random change from node id: an edge insert or delete (dst from a
// small set, so deletes hit), or a feature row set or removed.
func (g *gateWorkload) one(ctx context.Context, id uint64, rng *rand.Rand, hostsUpper bool) {
	lo, hi := gateUniverse(!hostsUpper || rng.IntN(2) == 0)
	vid := lo + rng.Uint64N(hi-lo)
	dlo, _ := gateUniverse(rng.IntN(2) == 0)
	dst := dlo + rng.Uint64N(12)
	switch op := rng.IntN(10); {
	case op < 8:
		insert := rng.IntN(5) < 3
		if g.write(ctx, id, vid, func(pid uint32, x *kv.Txn) error {
			if insert {
				return x.SetEdgeOut(pid, vid, gateEType, dst, 0, nil)
			}
			return x.Delete(kv.AdjOutKey(pid, vid, gateEType, dst, 0))
		}) {
			g.edgeOps.Add(1)
		} else {
			g.failedOps.Add(1)
		}
	default:
		set := rng.IntN(10) < 7
		row := gateRow(rng)
		if g.write(ctx, id, vid, func(pid uint32, x *kv.Txn) error {
			if set {
				return x.Set(kv.VertexPropKey(pid, vid, g.emb), row)
			}
			return x.Delete(kv.VertexPropKey(pid, vid, g.emb))
		}) {
			g.featOps.Add(1)
		} else {
			g.failedOps.Add(1)
		}
	}
}

// burst writes batches of edge and feature changes into partition 1 from
// node id, each batch one commit of many rows: bytes into the small ring,
// fast, and feature changes that do not wait on the slow single-op path.
//
// It runs until stop is set. Each commit is about a seventh of the ring
// (128 edges, 4 rows), so the ring turns over in a handful of commits: the
// lap costs a few round trips -- each commit is one PD timestamp and one
// raft entry, by design (§5.0) -- not hundreds.
func (g *gateWorkload) burst(ctx context.Context, id uint64, rng *rand.Rand, stop *atomic.Bool) {
	lo, hi := gateUniverse(true)
	for !stop.Load() && ctx.Err() == nil {
		const per = 128
		srcs := make([]uint64, per)
		dsts := make([]uint64, per)
		ins := make([]bool, per)
		const perRow = 4
		rowVIDs := make([]uint64, perRow)
		rowVals := make([][]byte, perRow)
		for i := range rowVIDs {
			rowVIDs[i] = lo + rng.Uint64N(hi-lo)
			if rng.IntN(10) < 7 {
				rowVals[i] = gateRow(rng)
			}
		}
		for i := range srcs {
			srcs[i] = lo + rng.Uint64N(hi-lo)
			dlo, _ := gateUniverse(rng.IntN(2) == 0)
			dsts[i] = dlo + rng.Uint64N(12)
			ins[i] = rng.IntN(5) < 3
		}
		if g.write(ctx, id, srcs[0], func(pid uint32, x *kv.Txn) error {
			for i := range srcs {
				var err error
				if ins[i] {
					err = x.SetEdgeOut(pid, srcs[i], gateEType, dsts[i], 0, nil)
				} else {
					err = x.Delete(kv.AdjOutKey(pid, srcs[i], gateEType, dsts[i], 0))
				}
				if err != nil {
					return err
				}
			}
			for i, vid := range rowVIDs {
				key := kv.VertexPropKey(pid, vid, g.emb)
				var err error
				if rowVals[i] != nil {
					err = x.Set(key, rowVals[i])
				} else {
					err = x.Delete(key)
				}
				if err != nil {
					return err
				}
			}
			return nil
		}) {
			g.edgeOps.Add(per)
			g.featOps.Add(perRow)
		}
		// Paced: the stall needs the stream's buffers full, which takes a
		// few hundred KB, not as much as a free-running writer produces.
		time.Sleep(10 * time.Millisecond)
	}
}

// GATE (design 2026-11-28 §1, §8): a continual-training replica attached to
// one node holds snapshot + every change after it = the graph, adjacency
// and features, across partitions on other nodes, while writes land from
// every node at once, a partition splits and merges back, a peer is killed
// and restarted, the replica crashes and resumes from its checkpoint, and
// a stall laps the attached node's small ring so the replica must resync.
// At the end its digest must equal a full read of the graph at a
// timestamp its watermark has passed -- exactly -- and the run must have
// exercised every one of those paths: a gate that passed because nothing
// raced, lapped, split or merged would assert nothing.
func TestContinualTrainingReplicaMatchesTheGraph(t *testing.T) {
	if _, err := osexec.LookPath("uv"); err != nil {
		t.Skip("uv not installed")
	}
	python := sidecarPython(t)

	// Partition 1 on every node, partition 2 on node 2 alone: node 1, the
	// attached node, hosts only partition 1, and its ring is the small one.
	c := StartWithSampling(t, 3, 2, WithManagedStore(), WithRanges(twoPartitionRanges),
		WithPlacement(map[uint32][]uint64{1: {1, 2, 3}, 2: {2}}), WithCloseInterval(100*time.Millisecond),
		WithDeltaRingBytes(map[uint64]int{1: gateRingBytes}))
	if !c.Serving(1).Hosts(1) || c.Serving(1).Hosts(2) {
		t.Fatalf("placement: node 1 hosts 1=%v 2=%v, want only partition 1", c.Serving(1).Hosts(1), c.Serving(1).Hosts(2))
	}
	c.reportAll(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	// One "emb" name, cluster-wide.
	emb := map[uint32]uint16{}
	for _, pid := range []uint32{1, 2} {
		cat, err := catalog.Open(c.Leader(pid).Store(), pid)
		if err != nil {
			t.Fatal(err)
		}
		if emb[pid], err = cat.EnsureProp("emb"); err != nil {
			t.Fatal(err)
		}
	}
	if emb[1] != emb[2] {
		t.Fatalf("emb is %d on partition 1 and %d on partition 2: the catalog is not cluster-wide", emb[1], emb[2])
	}
	g := &gateWorkload{c: c, emb: emb[1], logf: t.Logf}
	g.upper.Store(2)

	// The starting graph: every vertex, two edges each, a row on most.
	setup := rand.New(rand.NewPCG(1, 2))
	for _, side := range []bool{true, false} {
		lo, hi := gateUniverse(side)
		for v := lo; v < hi; v += 10 {
			first := v
			if !g.write(ctx, 2, first, func(pid uint32, x *kv.Txn) error {
				for vid := first; vid < min(first+10, hi); vid++ {
					if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
						return err
					}
					for j := uint64(0); j < 2; j++ {
						dlo, _ := gateUniverse(j == 0)
						if err := x.SetEdgeOut(pid, vid, gateEType, dlo+(vid+j)%12, 0, nil); err != nil {
							return err
						}
					}
					if vid%5 != 0 {
						if err := x.Set(kv.VertexPropKey(pid, vid, g.emb), gateRow(setup)); err != nil {
							return err
						}
					}
				}
				return nil
			}) {
				t.Fatalf("setup write at %d failed", first)
			}
		}
	}
	// Every replica applied the setup before the replica's snapshot read.
	c.RefreshAllSnapshots(t)

	dir := t.TempDir()
	p1lo, p1hi := gateUniverse(true)
	p2lo, p2hi := gateUniverse(false)
	rp := &replicaProc{t: t, python: python,
		ckpt: filepath.Join(dir, "replica.ckpt.json"), until: filepath.Join(dir, "until"),
		out: filepath.Join(dir, "digest.json"), logf: filepath.Join(dir, "replica.log"),
		dump: filepath.Join(dir, "state.json")}
	rp.args = []string{"--addr", c.Addr(1), "--groups", "emb",
		"--vids", fmt.Sprintf("%d:%d,%d:%d", p1lo, p1hi, p2lo, p2hi),
		"--since-file", rp.ckpt, "--until-file", rp.until, "--out", rp.out, "--dump", rp.dump, "--small-window"}
	rp.start()
	t.Cleanup(func() {
		if !rp.exited.Load() {
			_ = rp.cmd.Process.Signal(syscall.SIGCONT)
			_ = rp.cmd.Process.Kill()
		}
	})
	ck := rp.awaitCheckpoint("snapshot", 2*time.Minute, func(*replicaOut) bool { return true })
	t.Logf("replica snapshot read; subscribed from %d", ck.Watermark)

	// The writers: one per node, each changing the partitions it hosts.
	// StaleRetries is process-wide and counts every proposal refused for a
	// stale timestamp -- writes, closes, Settle's closes alike. Any of them
	// is the §5.0 ordering rule refusing an entry that raced past a newer
	// one, which is what the gate needs to have happened; it does not say
	// the writers' own writes raced.
	staleBefore := cluster.StaleRetries()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for id := uint64(1); id <= 3; id++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(id, 99))
			for {
				select {
				case <-stop:
					return
				default:
				}
				g.one(ctx, id, rng, id == 2)
				time.Sleep(5 * time.Millisecond)
			}
		}(id)
	}
	// Waits for write counts poll against the test's whole budget, not
	// Eventually's 20 s: under -race on a small runner the writers are
	// several times slower, and a count is a matter of time, not a hang.
	started := time.Now()
	awaitWrites := func(what string, done func() bool) {
		t.Helper()
		for !done() {
			if ctx.Err() != nil {
				t.Fatalf("waiting for %s: %v; %d edge and %d feature changes in %s",
					what, ctx.Err(), g.edgeOps.Load(), g.featOps.Load(), time.Since(started).Round(time.Second))
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	progress := func(n int64) {
		t.Helper()
		awaitWrites(fmt.Sprintf("%d writes", n), func() bool { return g.edgeOps.Load()+g.featOps.Load() >= n })
	}

	// A split of partition 2, then a merge of the child back into it.
	progress(300)
	c.SplitPartition(t, 2, 3, gateSplitAt)
	g.upper.Store(3)
	c.awaitDirectory(t, 1, 2, 3)
	progress(g.edgeOps.Load() + g.featOps.Load() + 300)
	if err := c.Leader(2).Merge(ctx, 2, 3); err != nil {
		t.Fatal(err)
	}
	g.upper.Store(2)
	c.awaitDirectory(t, 1, 2)
	t.Logf("split and merged at %d writes (ts %d)", g.edgeOps.Load()+g.featOps.Load(), c.now(t))

	// The peer holding partition 2 -- the merged stream's source for it --
	// is killed and restarted.
	progress(g.edgeOps.Load() + g.featOps.Load() + 300)
	g.mu.Lock()
	c.Kill(2)
	g.mu.Unlock()
	time.Sleep(time.Second)
	g.mu.Lock()
	c.Restart(t, 2)
	g.mu.Unlock()
	c.WaitForLeader(t, 2)
	c.reportAll(t)
	t.Logf("node 2 restarted at %d writes (ts %d)", g.edgeOps.Load()+g.featOps.Load(), c.now(t))

	// The replica crashes and a new process resumes from its checkpoint.
	progress(g.edgeOps.Load() + g.featOps.Load() + 300)
	rp.kill()
	rp.start()
	before := rp.checkpoint().Watermark
	rp.awaitCheckpoint("resume", time.Minute, func(ck *replicaOut) bool { return ck.Starts >= 2 && ck.Watermark > before })
	t.Logf("replica restarted at %d writes, resuming from %d", g.edgeOps.Load()+g.featOps.Load(), before)

	// Stall it while partition 1 takes a burst, so the attached node's
	// ring laps the replica: it must resync.
	//
	// A lap is a loss only if the stream's own cursor falls behind the
	// ring, and a stopped process's stream can buffer a lot -- the merger
	// queues 64 deltas, each up to a whole ring read, and gRPC's windows
	// grow with throughput -- so outrunning it is not a condition this test
	// can see, and under -race on a loaded runner it did not happen at all
	// (three stalls, every ring evicted past the stall, no drop, no
	// resync). The stall therefore holds until the node has DROPPED the
	// stopped subscriber (its send timeout, counted in
	// obs.DeltaSubscribersDropped): the stream and everything buffered for
	// it are gone, and the replica will resubscribe from its watermark,
	// which is at or below stallTS (it cannot have seen anything later).
	// And until the ring has evicted past stallTS. Both together are
	// exactly "the replica's resume cursor is below what the ring holds",
	// so the resubscription must resync. The replica runs with a 64 KiB
	// receive window (--small-window), which makes the drop come within a
	// few deltas rather than after megabytes.
	dropped := func() float64 { return testutil.ToFloat64(obs.DeltaSubscribersDropped.WithLabelValues("merged")) }
	resyncs := rp.checkpoint().Resyncs
	dropsBefore := dropped()
	rp.signal(syscall.SIGSTOP)
	stalled := time.Now()
	stallTS := c.now(t)
	t.Logf("stall from ts %d", stallTS)
	// One burst writer, on the attached node: the other nodes' writers keep
	// racing it, and more racers on one partition only buy stale-timestamp
	// retries.
	var stopBurst atomic.Bool
	burstDone := make(chan struct{})
	go func() {
		defer close(burstDone)
		g.burst(ctx, 1, rand.New(rand.NewPCG(1, 7)), &stopBurst)
	}()
	for dropped() <= dropsBefore || c.Serving(1).Ring(1).EvictedTS() <= stallTS {
		if ctx.Err() != nil {
			t.Fatalf("stall: after %s the node dropped the replica %v times and the ring evicted through %d (stall from %d): %v",
				time.Since(stalled).Round(time.Second), dropped()-dropsBefore, c.Serving(1).Ring(1).EvictedTS(), stallTS, ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	stopBurst.Store(true)
	<-burstDone
	after := c.now(t)
	rp.signal(syscall.SIGCONT)
	ck = rp.awaitCheckpoint("catch-up after the stall", 2*time.Minute, func(ck *replicaOut) bool { return ck.Watermark >= after })
	t.Logf("stall of %s: dropped, ring evicted through %d (stall from %d); replica resyncs %d -> %d",
		time.Since(stalled).Round(time.Millisecond), c.Serving(1).Ring(1).EvictedTS(), stallTS, resyncs, ck.Resyncs)
	// Not node 2's restart resync standing in for the lap: the stall must
	// itself have produced one.
	if ck.Resyncs <= resyncs {
		t.Fatalf("the replica resumed from below the ring and saw no resync\n%s", rp.logTail())
	}
	lapFrom := stallTS

	// Enough writes, then stop.
	awaitWrites("the edge and feature write counts", func() bool {
		return g.edgeOps.Load() >= gateEdgeOps && g.featOps.Load() >= gateFeatureOps
	})
	elapsed := time.Since(started).Seconds()
	t.Logf("write rates: %.0f edge changes/s, %.0f feature changes/s over %.1fs",
		float64(g.edgeOps.Load())/elapsed, float64(g.featOps.Load())/elapsed, elapsed)
	close(stop)
	wg.Wait()
	stale := cluster.StaleRetries() - staleBefore

	// T is above every write that will ever apply: each was stamped before
	// T was allocated. Once a holder's L passes T, nothing at or below T
	// can still land there, so its store at T is the final graph.
	end := c.now(t)
	holders := map[uint32]uint64{1: 1, 2: 2}
	for pid, node := range holders {
		Eventually(t, fmt.Sprintf("partition %d's L on node %d to pass %d", pid, node, end), func() bool {
			return c.Serving(node).Ring(pid).NewestTS() >= end
		})
	}
	if err := os.WriteFile(rp.until+".tmp", []byte(strconv.FormatUint(end, 10)), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(rp.until+".tmp", rp.until); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-rp.done:
		if err != nil {
			t.Fatalf("replica: %v\n%s", err, rp.logTail())
		}
	case <-time.After(3 * time.Minute):
		t.Fatalf("the replica's watermark never reached %d\n%s", end, rp.logTail())
	}
	b, err := os.ReadFile(rp.out)
	if err != nil {
		t.Fatal(err)
	}
	var got replicaOut
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	edges, rows := gateTruth(t, c, end, g.emb, holders)
	wantEdges, wantRows := gateDigest(edges, rows)

	t.Logf("writes: %d edge changes, %d feature changes (%d abandoned); %d stale-timestamp retries",
		g.edgeOps.Load(), g.featOps.Load(), g.failedOps.Load(), stale)
	t.Logf("replica: %d deltas over %d starts, %d resyncs (%d re-read), topology %v, watermark %d >= %d",
		got.Deltas, got.Starts, got.Resyncs, got.Redone, got.Topology, got.Watermark, end)
	for _, r := range got.ResyncLog {
		t.Logf("resync re-read [partition, range, at least, snapshots]: %s", r)
	}
	t.Logf("graph at %d: %d edges, %d rows; replica: %d edges, %d rows",
		end, len(edges), len(rows), got.EdgeCount, got.FeatureCount["emb"])
	if got.Edges != wantEdges || got.EdgeCount != len(edges) {
		t.Errorf("adjacency: replica %d edges digest %s, graph %d edges digest %s", got.EdgeCount, got.Edges, len(edges), wantEdges)
	}
	if got.Features["emb"] != wantRows || got.FeatureCount["emb"] != len(rows) {
		t.Errorf("features: replica %d rows digest %s, graph %d rows digest %s",
			got.FeatureCount["emb"], got.Features["emb"], len(rows), wantRows)
	}
	if t.Failed() {
		rp.explain(t, edges, rows)
	}

	// A write gives up only when the test's whole budget is gone: a
	// replica that stopped taking writes, not a race the retry absorbs.
	if n := g.failedOps.Load(); n != 0 {
		t.Errorf("%d writes never committed within the test's budget", n)
	}
	// Not vacuous: every path the gate is about was taken.
	if stale == 0 {
		t.Error("no stale-timestamp retry: the writers never raced, so the ordering rule went unexercised")
	}
	if got.Resyncs == 0 || got.Redone == 0 {
		t.Errorf("the replica saw %d resyncs and re-read %d: the ring lap was not exercised", got.Resyncs, got.Redone)
	}
	// The lap's resync was acted on: partition 1's range re-read at a floor
	// from inside the stall that lapped it.
	var lapRedone bool
	for _, raw := range got.ResyncLog {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var e []any
		if dec.Decode(&e) != nil || len(e) < 3 {
			continue
		}
		pid, _ := e[0].(json.Number)
		floor, _ := e[2].(json.Number)
		f, _ := strconv.ParseUint(string(floor), 10, 64)
		lapRedone = lapRedone || (string(pid) == "1" && f >= lapFrom)
	}
	if !lapRedone {
		t.Errorf("no re-read of partition 1 from after the lapping stall began (ts %d): resyncs %s", lapFrom, got.ResyncLog)
	}
	// Last-writer-wins would absorb a stream that went back in time within
	// a partition; the replica counts that separately.
	if len(got.OutOfOrder) != 0 {
		t.Errorf("the stream went back in time within a partition [partition, after, ts]: %s", got.OutOfOrder)
	}
	if got.Starts < 2 {
		t.Errorf("the replica started %d times; the resume from its checkpoint was not exercised", got.Starts)
	}
	var split, merged bool
	for _, ev := range got.Topology {
		kind, _ := ev[0].(string)
		split = split || kind == "split"
		merged = merged || kind == "merged_into" || kind == "merged_from"
	}
	if !split || !merged {
		t.Errorf("topology seen %v: want a split and a merge", got.Topology)
	}
	if t.Failed() {
		t.Logf("replica log:\n%s", rp.logTail())
	}
}
