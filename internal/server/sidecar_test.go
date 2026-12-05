package server

import (
	"bytes"
	"context"
	"net"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/sampling"
)

// oneRouter routes every vertex to partition 1 on node 1.
type oneRouter struct{}

func (oneRouter) Route(context.Context, uint64) (uint32, error) { return 1, nil }
func (oneRouter) Serve(context.Context, uint32) (uint64, error) { return 1, nil }
func (oneRouter) Invalidate()                                   {}
func (oneRouter) Partitions(context.Context) ([]sampling.PartitionInfo, error) {
	return []sampling.PartitionInfo{{ID: 1, Range: kv.VIDRange{Hi: ^uint64(0)}}}, nil
}

// The Python sidecar, against a real node: features it reads through the
// mapped group file equal what this test wrote, its tensors point into the
// mapping, and its memory does not grow with the rounds. Skipped where uv
// is absent.
func TestPythonSidecarReadsFeaturesZeroCopy(t *testing.T) {
	if _, err := osexec.LookPath("uv"); err != nil {
		t.Skip("uv not installed")
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	svc := sampling.NewService(sampling.Options{Self: 1})
	cn, err := cluster.Open(cluster.Config{
		NodeID: 1, Addr: addr, Listener: lis, Peers: map[uint64]string{1: addr},
		RaftDir: t.TempDir(), DataDir: t.TempDir(),
		Partitions: map[uint32]cluster.Partition{1: {Voters: []uint64{1}}},
		// As written; one partition defaults to managed.
		ManagedStore: cluster.StoreMode(false),
		RegisterServices: []func(*grpc.Server, *cluster.Node){
			func(gs *grpc.Server, _ *cluster.Node) { svc.Register(gs) },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cn.Close() }()
	if err := cn.Campaign(1); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for cn.LeaderID(1) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if cn.LeaderID(1) == 0 {
		t.Fatal("no leader")
	}

	const dims, n = 4, 64
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat, err := catalog.Open(cn.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	emb, err := cat.EnsureProp("emb")
	if err != nil {
		t.Fatal(err)
	}
	// Vertices 1..n*4: row = [v, v/2, v/4, v/8]; every vertex has 4 edges.
	for v := uint64(1); v <= n*4; v++ {
		vid := v
		if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
				return err
			}
			row := make([]float32, dims)
			for d := range row {
				row[d] = float32(vid) / float32(uint64(1)<<d)
			}
			if err := x.Set(kv.VertexPropKey(1, vid, emb), exec.EncodeValue(exec.Vector32(row))); err != nil {
				return err
			}
			for j := uint64(1); j <= 4; j++ {
				if err := x.SetEdgeOut(1, vid, 3, (vid*7+j)%(n*4)+1, 0, nil); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(t.TempDir(), "features")
	serving := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond, FeaturesDir: dir})
	defer serving.Close()
	svc.Bind(sampling.Binding{Local: serving, Router: oneRouter{}, Features: serving})
	if _, err := serving.Refresh(ctx, 1); err != nil {
		t.Fatal(err)
	}

	cmd := osexec.CommandContext(ctx, "uv", "run", "--extra", "test", "python", "-m", "triegraph.selftest",
		"--addr", addr, "--features-dir", dir, "--seeds", strconv.Itoa(n), "--rounds", "500",
		"--dims", strconv.Itoa(dims))
	cmd.Dir = filepath.Join("..", "..", "sidecar")
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	cmd.Env = append(os.Environ(), "PYTHONUNBUFFERED=1")
	if err := cmd.Run(); err != nil {
		t.Fatalf("selftest: %v\nstdout: %s\nstderr: %s", err, out.String(), errb.String())
	}
	t.Logf("selftest: %s", bytes.TrimSpace(out.Bytes()))
}
