package rpc

import (
	"context"
	"testing"

	"triegraph/internal/index"
)

// metaLocal serves fixed metadata, so the server's behaviour is testable
// without a Badger instance.
type metaLocal struct {
	exists map[uint64]bool
	props  map[uint64]map[uint16][]byte
	labels map[uint64]map[uint16]bool
	err    error
}

// Statistics are not what this fixture is about; the stub satisfies
// LocalStore and nothing here reads it.
func (m *metaLocal) PartitionCounters(uint32) (labels, etypes, outSrc, inSrc map[uint16]uint64,
	vertices uint64, err error) {
	return nil, nil, nil, nil, 0, nil
}

func (m *metaLocal) AdjCursor(uint64, uint32, uint64, uint16, bool) (index.Cursor, error) {
	return index.NewSliceCursor(nil), nil
}
func (m *metaLocal) LabelVertices(uint64, uint32, uint16) ([]uint64, error) { return nil, nil }

func (*metaLocal) Settle(context.Context, uint32, uint64) error        { return nil }
func (*metaLocal) RowGet(uint64, uint32, []byte) ([]byte, bool, error) { return nil, false, nil }
func (*metaLocal) RowScan(uint64, uint32, []byte, []byte, func(k, v []byte) error) error {
	return nil
}

func (m *metaLocal) VertexExists(_ uint64, _ uint32, vid uint64) (bool, error) {
	if m.err != nil {
		return false, m.err
	}
	return m.exists[vid], nil
}

func (m *metaLocal) VertexProp(_ uint64, _ uint32, vid uint64, prop uint16) ([]byte, bool, error) {
	if m.err != nil {
		return nil, false, m.err
	}
	v, ok := m.props[vid][prop]
	return v, ok, nil
}

func (m *metaLocal) VertexHasLabel(_ uint64, _ uint32, vid uint64, label uint16) (bool, error) {
	if m.err != nil {
		return false, m.err
	}
	return m.labels[vid][label], nil
}

func fixture() *metaLocal {
	return &metaLocal{
		exists: map[uint64]bool{1: true, 2: true},
		props: map[uint64]map[uint16][]byte{
			1: {7: []byte{4, 'a', 'l', 'i', 'c', 'e'}}, // tagString "alice"
		},
		labels: map[uint64]map[uint16]bool{
			1: {3: true},
			2: {4: true},
		},
	}
}

func TestFetchVertexMetaReturnsPropsAndLabels(t *testing.T) {
	s := NewExpansionService(fixture())
	resp, err := s.FetchVertexMeta(context.Background(), &FetchVertexMetaRequest{
		Pid: 1, Vids: []uint64{1, 2}, Props: []uint32{7}, Labels: []uint32{3, 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(resp.GetVertices()); n != 2 {
		t.Fatalf("returned %d vertices for 2 requested", n)
	}
	byVID := map[uint64]*VertexMetaPb{}
	for _, v := range resp.GetVertices() {
		byVID[v.GetVid()] = v
	}

	v1 := byVID[1]
	if !v1.GetExists() {
		t.Error("vertex 1 exists but was not marked so")
	}
	if len(v1.GetProps()) != 1 || v1.GetProps()[0].GetProp() != 7 {
		t.Errorf("vertex 1 props = %v, want property 7", v1.GetProps())
	}
	// has_labels is POSITIONAL: index i answers request labels[i].
	if got := v1.GetHasLabels(); len(got) != 2 || !got[0] || got[1] {
		t.Errorf("vertex 1 labels = %v, want [true false] for labels [3 4]", got)
	}

	// A vertex with none of the requested properties still comes back, with
	// an empty prop list — not omitted. Omission would be indistinguishable
	// from a dropped response.
	v2 := byVID[2]
	if v2 == nil || !v2.GetExists() {
		t.Fatal("vertex 2 was omitted or marked absent")
	}
	if len(v2.GetProps()) != 0 {
		t.Errorf("vertex 2 returned properties it does not have: %v", v2.GetProps())
	}
	if got := v2.GetHasLabels(); len(got) != 2 || got[0] || !got[1] {
		t.Errorf("vertex 2 labels = %v, want [false true]", got)
	}
}

// A vertex this partition does not hold must be marked absent, not returned
// as a bare vertex. Otherwise a misrouted request reads as a real vertex
// with no attributes, and the row comes back blank rather than wrong.
func TestFetchVertexMetaMarksAnAbsentVertex(t *testing.T) {
	s := NewExpansionService(fixture())
	resp, err := s.FetchVertexMeta(context.Background(), &FetchVertexMetaRequest{
		Pid: 1, Vids: []uint64{99}, Props: []uint32{7},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetVertices()) != 1 {
		t.Fatalf("returned %d vertices for 1 requested", len(resp.GetVertices()))
	}
	if resp.GetVertices()[0].GetExists() {
		t.Error("a vertex this partition does not hold was marked present")
	}
}

// A read failure is reported. An empty answer is a VALID answer here — a
// vertex really can have no properties — so a failure that arrives as one
// is invisible, and for labels it silently removes rows.
func TestFetchVertexMetaReportsAFailure(t *testing.T) {
	bad := fixture()
	bad.err = errBoom
	s := NewExpansionService(bad)
	resp, err := s.FetchVertexMeta(context.Background(), &FetchVertexMetaRequest{
		Pid: 1, Vids: []uint64{1}, Props: []uint32{7},
	})
	if err == nil && resp.GetError() == "" {
		t.Fatal("a failed metadata read came back as a clean empty vertex")
	}
}

// A request with neither properties nor labels is refused: it costs a round
// trip and can only return what the caller already knows.
func TestFetchVertexMetaRequiresSomethingToFetch(t *testing.T) {
	s := NewExpansionService(fixture())
	if _, err := s.FetchVertexMeta(context.Background(), &FetchVertexMetaRequest{
		Pid: 1, Vids: []uint64{1},
	}); err == nil {
		t.Error("a request asking for no attributes was accepted")
	}
}

// An unbounded vid list lets one caller pin arbitrary memory on a peer.
func TestFetchVertexMetaCapsTheBatch(t *testing.T) {
	vids := make([]uint64, MaxVertexMetaFetch+1)
	s := NewExpansionService(fixture())
	if _, err := s.FetchVertexMeta(context.Background(), &FetchVertexMetaRequest{
		Pid: 1, Vids: vids, Props: []uint32{7},
	}); err == nil {
		t.Errorf("a batch of %d vertices was accepted, above the %d cap",
			len(vids), MaxVertexMetaFetch)
	}
}
