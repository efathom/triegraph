package exec

import (
	"context"
	"sync"
	"testing"

	"google.golang.org/grpc"

	"triegraph/internal/rpc"
)

// deadlineClient records whether each unary call carried a deadline. The
// expansion server refuses one that does not (spec §11.4).
type deadlineClient struct {
	rpc.ExpansionClient
	mu  sync.Mutex
	got map[string]bool
}

func (d *deadlineClient) note(method string, ctx context.Context) {
	_, ok := ctx.Deadline()
	d.mu.Lock()
	d.got[method] = ok
	d.mu.Unlock()
}

func (d *deadlineClient) ScanLabel(ctx context.Context, _ *rpc.ScanLabelRequest,
	_ ...grpc.CallOption) (*rpc.ScanLabelResponse, error) {
	d.note("ScanLabel", ctx)
	return &rpc.ScanLabelResponse{}, nil
}

func (d *deadlineClient) ExpandBatch(ctx context.Context, in *rpc.ExpandBatchRequest,
	_ ...grpc.CallOption) (*rpc.ExpandBatchResponse, error) {
	d.note("ExpandBatch", ctx)
	out := &rpc.ExpandBatchResponse{}
	for _, v := range in.GetVids() {
		out.Expansions = append(out.Expansions, &rpc.VertexExpansion{Vid: v})
	}
	return out, nil
}

func (d *deadlineClient) FetchVertexMeta(ctx context.Context, in *rpc.FetchVertexMetaRequest,
	_ ...grpc.CallOption) (*rpc.FetchVertexMetaResponse, error) {
	d.note("FetchVertexMeta", ctx)
	out := &rpc.FetchVertexMetaResponse{}
	for _, v := range in.GetVids() {
		out.Vertices = append(out.Vertices, &rpc.VertexMetaPb{Vid: v})
	}
	return out, nil
}

// A query's context may carry no deadline -- a Bolt session's does not --
// and the unary expansion RPCs it makes must carry one anyway, or every
// remote partition refuses them.
func TestRemoteUnaryCallsCarryADeadlineWhenTheQueryHasNone(t *testing.T) {
	cl := &deadlineClient{got: map[string]bool{}}
	dial := dialerFunc(func(uint64) (rpc.ExpansionClient, error) { return cl, nil })
	loc := fakeLocator{boundary: 100}
	ctx := context.Background()

	if _, err := NewRoutedScanner(ctx, loc, dial, nil).scanOne(Location{PID: 2, Node: 2}, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRoutedBatchExpander(loc, dial, nil, []uint16{1}).ExpandBatch(ctx, []uint64{150}, true); err != nil {
		t.Fatal(err)
	}
	f := NewMetaFetcher(ctx, loc, dial, nil, MetaKeys{Props: []uint16{1}}, NewMetaCache(8))
	if err := f.Fetch([]uint64{150}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"ScanLabel", "ExpandBatch", "FetchVertexMeta"} {
		has, called := cl.got[m]
		if !called || !has {
			t.Errorf("%s: called %v, with a deadline %v; want a deadline", m, called, has)
		}
	}
}
