package exec

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"triegraph/internal/index"
	"triegraph/internal/rpc"
)

// fakeLocator splits the vid space at a boundary: below is local, at or
// above is remote. Two partitions is enough — the question under test is
// "does it pick the right side", which does not get harder at three.
type fakeLocator struct {
	boundary uint64
	fail     uint64 // a vid that has no route
}

func (f fakeLocator) Partitions() []Location {
	return []Location{
		{PID: 1, Node: 1, Local: true},
		{PID: 2, Node: 2},
	}
}

func (f fakeLocator) Locate(vid uint64) (Location, error) {
	if vid == f.fail {
		return Location{}, errors.New("no route")
	}
	if vid < f.boundary {
		return Location{PID: 1, Node: 1, Local: true}, nil
	}
	return Location{PID: 2, Node: 2, Local: false}, nil
}

// fakeLocal serves partition 1 from an in-memory adjacency map.
type fakeLocal struct {
	pid uint32
	adj map[uint64][]uint64
}

func (f fakeLocal) SourceFor(pid uint32) (CursorSource, bool) {
	if pid != f.pid {
		return nil, false
	}
	return f, true
}
func (f fakeLocal) Out(vid uint64) index.Cursor { return index.NewSliceCursor(f.adj[vid]) }
func (f fakeLocal) In(vid uint64) index.Cursor  { return index.NewSliceCursor(f.adj[vid]) }

func TestRoutedSourceReadsLocallyWithoutDialling(t *testing.T) {
	dialled := 0
	src := NewRoutedCursorSource(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) {
			dialled++
			return nil, errors.New("should not have dialled")
		}),
		fakeLocal{pid: 1, adj: map[uint64][]uint64{7: {8, 9}}},
		[]uint16{1})
	defer src.Close()

	c := src.Out(7)
	defer c.Close()
	got := drainCursor(c)
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != 8 {
		t.Errorf("local expansion = %v, want [8 9]", got)
	}
	if dialled != 0 {
		t.Errorf("dialled %d times for a local vertex; a local read must not touch the network", dialled)
	}
}

func TestRoutedSourceDialsForARemoteVertex(t *testing.T) {
	cl := &fakeExpansionClient{adj: map[uint64][]uint64{200: {1, 2, 3}}}
	src := NewRoutedCursorSource(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(node uint64) (rpc.ExpansionClient, error) {
			if node != 2 {
				t.Errorf("dialled node %d, want the one serving partition 2", node)
			}
			return cl, nil
		}),
		fakeLocal{pid: 1},
		[]uint16{1})
	defer src.Close()

	c := src.Out(200)
	defer c.Close()
	got := drainCursor(c)
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Errorf("remote expansion = %v, want [1 2 3]", got)
	}
	// The partition id must reach the server: without it the remote node
	// reads the wrong keyspace and returns nothing, which looks exactly
	// like a vertex with no edges.
	if cl.lastPID != 2 {
		t.Errorf("opened against partition %d, want 2", cl.lastPID)
	}
}

// A vertex nothing owns is an error, not an empty expansion. This is the
// failure mode a split introduces, and reading it as "no neighbours" turns
// a routing bug into a silently short result set.
func TestRoutedSourceReportsAnUnroutableVertex(t *testing.T) {
	src := NewRoutedCursorSource(context.Background(),
		fakeLocator{boundary: 100, fail: 55},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) { return nil, nil }),
		fakeLocal{pid: 1}, []uint16{1})
	defer src.Close()

	c := src.Out(55)
	defer c.Close()
	if !c.AtEnd() {
		t.Error("an unroutable vertex yielded a neighbour")
	}
	if c.Err() == nil {
		t.Fatal("an unroutable vertex expanded to nothing without an error")
	}
}

// A partition the locator calls local but which this node does not actually
// serve is a directory/reality mismatch. It must be an error too.
func TestRoutedSourceReportsAMissingLocalPartition(t *testing.T) {
	src := NewRoutedCursorSource(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) { return nil, nil }),
		fakeLocal{pid: 99}, []uint16{1}) // serves 99, locator says 1
	defer src.Close()

	c := src.Out(7)
	defer c.Close()
	if !c.AtEnd() || c.Err() == nil {
		t.Fatal("a partition this node does not serve looked like an empty vertex")
	}
}

// Close releases cursors the caller abandoned — an early LIMIT leaves open
// gRPC streams otherwise, and those hold a server-side Badger iterator.
func TestRoutedSourceCloseReleasesAbandonedCursors(t *testing.T) {
	cl := &fakeExpansionClient{adj: map[uint64][]uint64{200: {1, 2, 3}}}
	src := NewRoutedCursorSource(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) { return cl, nil }),
		fakeLocal{pid: 1}, []uint16{1})

	c := src.Out(200)
	c.Next() // take one neighbour and walk away
	src.Close()

	if !c.AtEnd() {
		t.Error("Close left an abandoned cursor open; the server keeps an iterator pinned")
	}
}

func drainCursor(c index.Cursor) []uint64 {
	var out []uint64
	for !c.AtEnd() {
		out = append(out, c.Key())
		c.Next()
	}
	return out
}

type dialerFunc func(uint64) (rpc.ExpansionClient, error)

func (f dialerFunc) Expansion(node uint64) (rpc.ExpansionClient, error) { return f(node) }

// fakeExpansionClient answers both RPCs from an adjacency map, recording
// the partition it was asked about.
type fakeExpansionClient struct {
	adj     map[uint64][]uint64
	labels  []uint64
	lastPID uint32
	batches int
}

func (f *fakeExpansionClient) Expand(ctx context.Context,
	opts ...grpc.CallOption) (rpc.Expansion_ExpandClient, error) {
	return &fakeExpandStream{f: f}, nil
}

// Metadata is exercised by routedmeta_test.go's own client; this stub only
// keeps fakeExpansionClient satisfying rpc.ExpansionClient.
func (f *fakeExpansionClient) FetchVertexMeta(ctx context.Context, in *rpc.FetchVertexMetaRequest,
	opts ...grpc.CallOption) (*rpc.FetchVertexMetaResponse, error) {
	return &rpc.FetchVertexMetaResponse{}, nil
}

// Statistics are gathered by server.Distributed, not by anything in exec;
// this stub only keeps fakeExpansionClient satisfying rpc.ExpansionClient.
func (f *fakeExpansionClient) PartitionStats(ctx context.Context, in *rpc.PartitionStatsRequest,
	opts ...grpc.CallOption) (*rpc.PartitionStatsResponse, error) {
	return &rpc.PartitionStatsResponse{}, nil
}

// Raw rows are a write transaction's (server.ClusterTx); nothing in exec
// asks for them.
func (f *fakeExpansionClient) ReadRows(ctx context.Context, in *rpc.ReadRowsRequest,
	opts ...grpc.CallOption) (*rpc.ReadRowsResponse, error) {
	return &rpc.ReadRowsResponse{}, nil
}

func (f *fakeExpansionClient) ScanLabel(ctx context.Context, in *rpc.ScanLabelRequest,
	opts ...grpc.CallOption) (*rpc.ScanLabelResponse, error) {
	f.lastPID = in.GetPid()
	return &rpc.ScanLabelResponse{Vids: f.labels}, nil
}

func (f *fakeExpansionClient) ExpandBatch(ctx context.Context, in *rpc.ExpandBatchRequest,
	opts ...grpc.CallOption) (*rpc.ExpandBatchResponse, error) {
	f.lastPID = in.GetPid()
	f.batches++
	out := &rpc.ExpandBatchResponse{}
	for _, vid := range in.GetVids() {
		out.Expansions = append(out.Expansions, &rpc.VertexExpansion{
			Vid: vid, Neighbours: f.adj[vid],
		})
	}
	return out, nil
}

// fakeExpandStream answers Open/Seek/Next against the map, exactly as the
// real server does against Badger.
type fakeExpandStream struct {
	f    *fakeExpansionClient
	keys []uint64
	pos  int
}

func (s *fakeExpandStream) Send(req *rpc.ExpandRequest) error {
	switch r := req.GetReq().(type) {
	case *rpc.ExpandRequest_Open:
		s.f.lastPID = r.Open.GetPid()
		s.keys = s.f.adj[r.Open.GetVid()]
		s.pos = 0
	case *rpc.ExpandRequest_Seek:
		s.pos = 0
		for s.pos < len(s.keys) && s.keys[s.pos] < r.Seek {
			s.pos++
		}
	case *rpc.ExpandRequest_Next:
		s.pos++
	}
	return nil
}

func (s *fakeExpandStream) Recv() (*rpc.ExpandResponse, error) {
	if s.pos >= len(s.keys) {
		return &rpc.ExpandResponse{AtEnd: true}, nil
	}
	return &rpc.ExpandResponse{Key: s.keys[s.pos]}, nil
}

func (s *fakeExpandStream) CloseSend() error             { return nil }
func (s *fakeExpandStream) Context() context.Context     { return context.Background() }
func (s *fakeExpandStream) RecvMsg(any) error            { return nil }
func (s *fakeExpandStream) SendMsg(any) error            { return nil }
func (s *fakeExpandStream) Header() (metadata.MD, error) { return nil, nil }
func (s *fakeExpandStream) Trailer() metadata.MD         { return nil }

// A scan must reach EVERY partition. An anchor scan has no vertex to route
// by, so a scanner that asked only the local partition would return the
// anchors that happened to live where the query was planned — a short
// result set that looks complete.
func TestRoutedScannerAsksEveryPartition(t *testing.T) {
	cl := &fakeExpansionClient{labels: []uint64{300, 200}}
	sc := NewRoutedScanner(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) { return cl, nil }),
		labelFunc(func(pid uint32, _ uint16) ([]uint64, error) {
			if pid != 1 {
				t.Errorf("local scan of partition %d; only 1 is local", pid)
			}
			return []uint64{7, 3}, nil
		}))

	got, err := sc.ScanLabel(5)
	if err != nil {
		t.Fatal(err)
	}
	want := []uint64{3, 7, 200, 300}
	if len(got) != len(want) {
		t.Fatalf("scan returned %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("scan returned %v, want %v (ascending across partitions)", got, want)
		}
	}
}

// One partition failing fails the scan. A partial scan is worse than none:
// it is a result set that is short but looks complete.
func TestRoutedScannerFailsWhenAPartitionDoes(t *testing.T) {
	sc := NewRoutedScanner(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) {
			return nil, errors.New("node is down")
		}),
		labelFunc(func(uint32, uint16) ([]uint64, error) { return []uint64{1}, nil }))

	if _, err := sc.ScanLabel(5); err == nil {
		t.Fatal("a scan with an unreachable partition returned a partial answer as success")
	}
}

type labelFunc func(pid uint32, label uint16) ([]uint64, error)

func (f labelFunc) LabelVertices(pid uint32, label uint16) ([]uint64, error) { return f(pid, label) }
