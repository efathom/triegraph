package exec

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"

	"triegraph/internal/rpc"
)

// mapMeta serves metadata for the partitions this node owns.
type mapMeta struct {
	props  map[uint64]map[uint16][]byte
	labels map[uint64]map[uint16]bool
	exists map[uint64]bool
	err    error
	// readAt records every timestamp a read was asked at.
	readAt []uint64
}

func (m *mapMeta) VertexExists(ts uint64, _ uint32, vid uint64) (bool, error) {
	m.readAt = append(m.readAt, ts)
	if m.err != nil {
		return false, m.err
	}
	return m.exists[vid], nil
}
func (m *mapMeta) VertexProp(ts uint64, _ uint32, vid uint64, p uint16) ([]byte, bool, error) {
	m.readAt = append(m.readAt, ts)
	if m.err != nil {
		return nil, false, m.err
	}
	v, ok := m.props[vid][p]
	return v, ok, nil
}
func (m *mapMeta) VertexHasLabel(ts uint64, _ uint32, vid uint64, l uint16) (bool, error) {
	m.readAt = append(m.readAt, ts)
	if m.err != nil {
		return false, m.err
	}
	return m.labels[vid][l], nil
}

func newFetcher(t *testing.T, local *mapMeta, cl rpc.ExpansionClient) *MetaFetcher {
	t.Helper()
	return NewMetaFetcher(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) {
			if cl == nil {
				return nil, errors.New("should not have dialled")
			}
			return cl, nil
		}),
		local,
		MetaKeys{Props: []uint16{1, 2}, Labels: []uint16{3}},
		NewMetaCache(64))
}

// THE BUG THIS PLAN EXISTS FOR: a label check on a vertex outside the base
// partition returned false, and a false label check does not blank a
// column — it drops the row.
func TestRoutedLabelSourceSeesARemoteLabel(t *testing.T) {
	remote := &fakeMetaClient{
		exists: map[uint64]bool{200: true},
		labels: map[uint64]map[uint16]bool{200: {3: true}},
	}
	f := newFetcher(t, &mapMeta{}, remote)
	ls := NewRoutedLabelSource(f)

	has, err := ls.HasLabel(200, 3) // vid 200 is remote
	if err != nil {
		t.Fatal(err)
	}
	if !has {
		t.Fatal("a label a REMOTE vertex carries reported false; " +
			"this is the bug that silently drops rows")
	}
}

func TestRoutedPropertySourceReadsARemoteProperty(t *testing.T) {
	remote := &fakeMetaClient{
		exists: map[uint64]bool{200: true},
		props:  map[uint64]map[uint16][]byte{200: {1: EncodeValue(Str("alice"))}},
	}
	f := newFetcher(t, &mapMeta{}, remote)
	ps := NewRoutedPropertySource(f)

	v, err := ps.Prop(200, 1)
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := v.AsString(); s != "alice" {
		t.Errorf("remote property = %v, want alice", v)
	}
}

// A local vertex must not touch the network.
func TestRoutedMetaReadsLocallyWithoutDialling(t *testing.T) {
	local := &mapMeta{
		exists: map[uint64]bool{7: true},
		props:  map[uint64]map[uint16][]byte{7: {1: EncodeValue(Int(42))}},
		labels: map[uint64]map[uint16]bool{7: {3: true}},
	}
	f := newFetcher(t, local, nil) // dialling fails loudly
	v, err := NewRoutedPropertySource(f).Prop(7, 1)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := v.AsInt(); n != 42 {
		t.Errorf("local property = %v, want 42", v)
	}
}

// ONE fetch fills every attribute the query mentions. Asking for a second
// property of the same vertex must not cross the network again — that is
// what makes a per-attribute interface survivable.
func TestRoutedMetaFetchesAVertexOnce(t *testing.T) {
	remote := &fakeMetaClient{
		exists: map[uint64]bool{200: true},
		props: map[uint64]map[uint16][]byte{
			200: {1: EncodeValue(Str("a")), 2: EncodeValue(Str("b"))},
		},
		labels: map[uint64]map[uint16]bool{200: {3: true}},
	}
	f := newFetcher(t, &mapMeta{}, remote)
	ps, ls := NewRoutedPropertySource(f), NewRoutedLabelSource(f)

	for _, get := range []func() error{
		func() error { _, err := ps.Prop(200, 1); return err },
		func() error { _, err := ps.Prop(200, 2); return err },
		func() error { _, err := ls.HasLabel(200, 3); return err },
	} {
		if err := get(); err != nil {
			t.Fatal(err)
		}
	}
	if remote.calls != 1 {
		t.Errorf("%d fetches for three attributes of one vertex, want 1", remote.calls)
	}
}

// An unset property is Null, not an error. A vertex really can lack one.
func TestRoutedPropertySourceReturnsNullForAnUnsetProperty(t *testing.T) {
	remote := &fakeMetaClient{exists: map[uint64]bool{200: true}}
	f := newFetcher(t, &mapMeta{}, remote)
	v, err := NewRoutedPropertySource(f).Prop(200, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !v.IsNull() {
		t.Errorf("an unset property returned %v, want null", v)
	}
}

// A vertex that routes nowhere is an ERROR. Returning false here would drop
// the row, which is exactly the failure being fixed.
func TestRoutedMetaReportsAnUnroutableVertex(t *testing.T) {
	f := NewMetaFetcher(context.Background(),
		fakeLocator{boundary: 100, fail: 55},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) { return nil, nil }),
		&mapMeta{}, MetaKeys{Labels: []uint16{3}}, NewMetaCache(4))

	if _, err := NewRoutedLabelSource(f).HasLabel(55, 3); err == nil {
		t.Fatal("an unroutable vertex reported a label answer instead of an error")
	}
}

// An unreachable partition is an error too, for the same reason.
func TestRoutedMetaReportsAnUnreachableNode(t *testing.T) {
	f := NewMetaFetcher(context.Background(),
		fakeLocator{boundary: 100},
		dialerFunc(func(uint64) (rpc.ExpansionClient, error) {
			return nil, errors.New("node is down")
		}),
		&mapMeta{}, MetaKeys{Labels: []uint16{3}}, NewMetaCache(4))

	if _, err := NewRoutedLabelSource(f).HasLabel(200, 3); err == nil {
		t.Fatal("an unreachable partition reported 'no such label' instead of failing")
	}
}

// Fetch resolves a batch: one request per partition, not one per vertex.
func TestMetaFetcherBatchesByPartition(t *testing.T) {
	remote := &fakeMetaClient{exists: map[uint64]bool{200: true, 201: true, 202: true}}
	local := &mapMeta{exists: map[uint64]bool{1: true, 2: true}}
	f := newFetcher(t, local, remote)

	if err := f.Fetch([]uint64{1, 200, 2, 201, 202}); err != nil {
		t.Fatal(err)
	}
	if remote.calls != 1 {
		t.Errorf("%d requests for three remote vertices in one batch, want 1", remote.calls)
	}
	// Everything asked for is now cached: no lookup below may dial again.
	remote.fail = true
	for _, vid := range []uint64{1, 2, 200, 201, 202} {
		if _, err := f.Lookup(vid); err != nil {
			t.Errorf("vertex %d was not cached by Fetch: %v", vid, err)
		}
	}
}

// fakeMetaClient answers FetchVertexMeta from maps, counting requests.
type fakeMetaClient struct {
	fakeExpansionClient
	exists map[uint64]bool
	props  map[uint64]map[uint16][]byte
	labels map[uint64]map[uint16]bool
	calls  int
	fail   bool
}

func (f *fakeMetaClient) FetchVertexMeta(ctx context.Context, in *rpc.FetchVertexMetaRequest,
	opts ...grpc.CallOption) (*rpc.FetchVertexMetaResponse, error) {
	if f.fail {
		return nil, errors.New("no more fetches expected")
	}
	f.calls++
	out := &rpc.FetchVertexMetaResponse{}
	for _, vid := range in.GetVids() {
		v := &rpc.VertexMetaPb{Vid: vid, Exists: f.exists[vid]}
		for _, p := range in.GetProps() {
			if raw, ok := f.props[vid][uint16(p)]; ok {
				v.Props = append(v.Props, &rpc.PropertyPb{Prop: p, Value: raw})
			}
		}
		v.HasLabels = make([]bool, len(in.GetLabels()))
		for i, l := range in.GetLabels() {
			v.HasLabels[i] = f.labels[vid][uint16(l)]
		}
		out.Vertices = append(out.Vertices, v)
	}
	return out, nil
}

// A local partition's metadata is read at the query's read timestamp, so a
// query sees nothing committed above it.
func TestLocalMetadataIsReadAtTheQueryReadTS(t *testing.T) {
	local := &mapMeta{
		exists: map[uint64]bool{5: true},
		props:  map[uint64]map[uint16][]byte{5: {1: EncodeValue(Str("x"))}},
		labels: map[uint64]map[uint16]bool{5: {3: true}},
	}
	f := newFetcher(t, local, nil)
	f.SetReadTS(42)
	if _, err := f.Lookup(5); err != nil {
		t.Fatal(err)
	}
	if len(local.readAt) == 0 {
		t.Fatal("no local read")
	}
	for _, ts := range local.readAt {
		if ts != 42 {
			t.Fatalf("local reads at %v, want every one at the read timestamp 42", local.readAt)
		}
	}
}
