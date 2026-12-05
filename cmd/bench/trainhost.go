// Command triegraph-bench train-host: the M4-6c gate's server (design
// 2026-11-30). It serves an ogbn-products store -- loaded with
// `bench ogb load --managed` -- the way the daemon would: a single-node
// cluster linked to an in-process PD (timestamps, catalog ids), the
// sampling service with feature groups and the delta stream. With
// --churn-rate it also replaces random `emb` rows through the node's
// normal write path and logs each one as it lands, so the gate can check
// every row the trainer is served against what was written.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/ogb"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
	"triegraph/internal/server"
)

// trainHostConfig places a host's state. DataDir is the loaded store;
// RaftDir and PDDir start empty and are the host's own.
type trainHostConfig struct {
	DataDir, RaftDir, PDDir string
	Listen                  string // "127.0.0.1:0" picks a port
	RingBytes               int    // per-partition delta ring; 0 = the default
	CloseInterval           time.Duration
}

type trainHost struct {
	Addr    string
	pdNode  *pd.Node
	pdc     *pd.Client
	node    *cluster.Node
	serving *server.Serving
	embID   uint16

	mu      sync.Mutex
	pending map[string]chan uint64 // emb key -> the write's store ts

	// write replaces one row and returns the store ts it landed at;
	// writeRow, or a test's stand-in.
	write func(ctx context.Context, vid uint64, row []float32) (uint64, error)
}

const trainPID = 1

func listen(addr string) (net.Listener, string, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, "", err
	}
	return l, l.Addr().String(), nil
}

// openTrainHost brings up PD, the node and the sampling service.
func openTrainHost(cfg trainHostConfig) (*trainHost, error) {
	h := &trainHost{pending: map[string]chan uint64{}}
	pdLis, pdAddr, err := listen("127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	h.pdNode, err = pd.Open(pd.Config{NodeID: 1, Addr: pdAddr, Listener: pdLis,
		Peers: map[uint64]string{1: pdAddr}, RaftDir: cfg.PDDir, TickMS: 100,
		SaveInterval: 200 * time.Millisecond, Sizing: pd.SizingConfig{NoSplit: true, NoMerge: true, Replicas: 1}})
	if err != nil {
		return nil, fmt.Errorf("open PD: %w", err)
	}
	h.pdc, err = pd.NewClient(map[uint64]string{1: pdAddr}, pd.ClientOptions{Timeout: 3 * time.Second})
	if err != nil {
		h.Close()
		return nil, err
	}
	lis, addr, err := listen(cfg.Listen)
	if err != nil {
		h.Close()
		return nil, err
	}
	h.Addr = addr
	if err := h.bootstrap(addr); err != nil {
		_ = lis.Close()
		h.Close()
		return nil, err
	}

	svc := sampling.NewService(sampling.Options{Self: 1})
	h.node, err = cluster.Open(cluster.Config{
		NodeID: 1, Addr: addr, Listener: lis, Peers: map[uint64]string{1: addr},
		Partitions: map[uint32]cluster.Partition{trainPID: {Voters: []uint64{1}}},
		RaftDir:    cfg.RaftDir, DataDir: cfg.DataDir, TickMS: 100, ManagedStore: cluster.StoreMode(true),
		CloseInterval: cfg.CloseInterval,
		RegisterServices: []func(*grpc.Server, *cluster.Node){
			func(gs *grpc.Server, _ *cluster.Node) { svc.Register(gs) },
		},
	})
	if err != nil {
		h.Close()
		return nil, fmt.Errorf("open node: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := h.node.StartPDLink(ctx, h.pdc, 5*time.Second); err != nil {
		h.Close()
		return nil, err
	}
	h.node.OnApply(h.observe)
	h.serving = server.NewServing(h.node, h.pdc, server.ServingOptions{DeltaRingBytes: cfg.RingBytes})
	svc.Bind(sampling.Binding{
		Local: h.serving, Router: sampling.NewPDRouter(h.pdc, 1),
		Features: h.serving, Deltas: h.serving,
	})
	cat, err := catalog.Open(h.node.Store(), trainPID)
	if err != nil {
		h.Close()
		return nil, err
	}
	id, ok := cat.PropID(ogb.PropEmb)
	if !ok {
		h.Close()
		return nil, fmt.Errorf("the store has no %q property; is it an ogb load?", ogb.PropEmb)
	}
	h.embID = id
	h.write = h.writeRow
	return h, nil
}

// bootstrap gives PD the one store and partition, retrying while PD elects.
func (h *trainHost) bootstrap(nodeAddr string) error {
	req := &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{{Id: 1, Addr: nodeAddr}},
		Partitions: []*rpc.PartitionMetaPb{{Id: trainPID, Voters: []uint64{1},
			RangeLo: 0, RangeHi: math.MaxUint64}},
	}
	deadline := time.Now().Add(time.Minute)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := h.pdc.Bootstrap(ctx, req)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("bootstrap PD: %w", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// observe reports a churn write's store ts once its batch has applied.
func (h *trainHost) observe(e cluster.ApplyEvent) {
	if e.PID != trainPID || len(e.Ops) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.pending) == 0 {
		return
	}
	for _, op := range e.Ops {
		if ch, ok := h.pending[string(op.Key)]; ok {
			ch <- e.TS
			delete(h.pending, string(op.Key))
		}
	}
}

func (h *trainHost) Close() {
	if h.serving != nil {
		h.serving.Close()
	}
	if h.node != nil {
		_ = h.node.Close()
	}
	if h.pdNode != nil {
		_ = h.pdNode.Close()
	}
}

// churnRow is the row a churn write sets: deterministic in (seed, i).
func churnRow(r *rand.Rand) []float32 {
	row := make([]float32, ogb.Dims)
	for i := range row {
		row[i] = float32(r.NormFloat64())
	}
	return row
}

// rowHash is sha256 of the row as little-endian float32 bytes: what a
// reader computes from the tensor it was served.
func rowHash(row []float32) string {
	b := make([]byte, 4*len(row))
	for i, f := range row {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(f))
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// writeRow replaces vid's emb row and returns the store ts it landed at.
func (h *trainHost) writeRow(ctx context.Context, vid uint64, row []float32) (uint64, error) {
	key := kv.VertexPropKey(trainPID, vid, h.embID)
	ch := make(chan uint64, 1)
	h.mu.Lock()
	h.pending[string(key)] = ch
	h.mu.Unlock()
	val := exec.EncodeValue(exec.Vector32(row))
	err := h.node.Write(ctx, trainPID, func(x *kv.Txn) error {
		return x.Set(bytes.Clone(key), val)
	})
	// A failed write may still have landed (a timeout after the proposal):
	// wait a little for its apply either way, so a landed write is logged.
	wait := time.Minute
	if err != nil {
		wait = 5 * time.Second
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case ts := <-ch:
		return ts, nil
	case <-t.C:
	case <-ctx.Done():
	}
	h.mu.Lock()
	delete(h.pending, string(key))
	h.mu.Unlock()
	if err == nil {
		err = fmt.Errorf("write of %d applied nowhere within %s", vid, wait)
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	return 0, err
}

// churnSeed is seed, or a fresh one per run when seed is 0.
func churnSeed(seed int64) int64 {
	if seed != 0 {
		return seed
	}
	return time.Now().UnixNano()
}

// pickVID draws a churn target: from vids when there are any, else from
// [1, maxVID].
func pickVID(r *rand.Rand, maxVID uint64, vids []uint64) uint64 {
	if len(vids) > 0 {
		return vids[r.Intn(len(vids))]
	}
	return 1 + uint64(r.Int63n(int64(maxVID)))
}

// churn writes `rate` rows a second to random vids (from vids, or in
// [1, maxVID]) until ctx ends, one line per landed write:
// "<vid> <ts> <sha256 of the row>".
func (h *trainHost) churn(ctx context.Context, rate int, seed int64, maxVID uint64, vids []uint64, out io.Writer) error {
	r := rand.New(rand.NewSource(seed))
	tick := time.NewTicker(time.Second / time.Duration(rate))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		vid := pickVID(r, maxVID, vids)
		row := churnRow(r)
		ts, err := h.write(ctx, vid, row)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			// Transient (PD or Raft busy): this write did not land, so it is
			// not logged; churn goes on.
			log.Printf("train-host: churn write of %d: %v (skipped)", vid, err)
			continue
		}
		if _, err := fmt.Fprintf(out, "%d %d %s\n", vid, ts, rowHash(row)); err != nil {
			return err
		}
	}
}

// trainHostCmd is `bench train-host`.
func trainHostCmd(args []string) int {
	fs := flag.NewFlagSet("train-host", flag.ExitOnError)
	data := fs.String("data", "", "store loaded with `bench ogb load --managed` (required)")
	state := fs.String("state", "", "directory for the host's raft and PD state (default: <data>.host)")
	addr := fs.String("listen", "127.0.0.1:0", "sampling service address")
	rate := fs.Int("churn-rate", 0, "emb rows replaced per second (0 = no churn)")
	seed := fs.Int64("churn-seed", 0, "churn RNG seed (0 = fresh per run: the store persists across runs, "+
		"and a repeated seed rewrites rows a coherence check would then mistake for later writes)")
	logPath := fs.String("churn-log", "", "where churn writes are logged (required with --churn-rate)")
	maxVID := fs.Uint64("churn-max-vid", 2449029, "churn picks vids in [1, this] (products: 2,449,029 nodes)")
	ring := fs.Int("ring-bytes", 0, "per-partition delta ring bytes (0 = default; small forces resyncs)")
	vidsPath := fs.String("churn-vids", "", "file of vids (one per line) churn draws from, e.g. the gate's --emit-hot")
	_ = fs.Parse(args)
	if *data == "" || (*rate > 0 && *logPath == "") {
		fs.Usage()
		return 2
	}
	if *state == "" {
		*state = filepath.Clean(*data) + ".host"
	}
	h, err := openTrainHost(trainHostConfig{DataDir: *data, RaftDir: filepath.Join(*state, "raft"),
		PDDir: filepath.Join(*state, "pd"), Listen: *addr, RingBytes: *ring})
	if err != nil {
		log.Printf("train-host: %v", err)
		return 1
	}
	defer h.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Printf("ready %s\n", h.Addr)
	if *rate > 0 {
		f, err := os.Create(*logPath)
		if err != nil {
			log.Printf("train-host: %v", err)
			return 1
		}
		defer func() { _ = f.Close() }()
		var vids []uint64
		if *vidsPath != "" {
			if vids, err = readVIDs(*vidsPath); err != nil {
				log.Printf("train-host: %v", err)
				return 1
			}
		}
		if err := h.churn(ctx, *rate, churnSeed(*seed), *maxVID, vids, f); err != nil {
			log.Printf("train-host: %v", err)
			return 1
		}
		return 0
	}
	<-ctx.Done()
	return 0
}

// readVIDs reads one decimal vid per line.
func readVIDs(path string) ([]uint64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, line := range strings.Fields(string(b)) {
		v, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		out = append(out, v)
	}
	return out, nil
}
