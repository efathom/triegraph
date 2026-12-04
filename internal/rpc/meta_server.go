package rpc

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaxVertexMetaFetch caps how many vertices one request may ask about.
//
// Without a cap a single caller can make a peer materialise an arbitrary
// number of vertices. 4096 is comfortably above the prefetch operator's
// block size, so the cap is a backstop against a malformed or hostile
// caller rather than something the normal path ever meets.
const MaxVertexMetaFetch = 4096

// FetchVertexMeta returns labels and properties for many vertices at once.
func (s *ExpansionService) FetchVertexMeta(ctx context.Context,
	req *FetchVertexMetaRequest) (*FetchVertexMetaResponse, error) {
	if len(req.GetProps()) == 0 && len(req.GetLabels()) == 0 {
		return nil, status.Error(codes.InvalidArgument,
			"rpc: a metadata fetch must ask for at least one property or label")
	}
	if len(req.GetVids()) > MaxVertexMetaFetch {
		return nil, status.Errorf(codes.InvalidArgument,
			"rpc: metadata fetch of %d vertices exceeds the %d cap",
			len(req.GetVids()), MaxVertexMetaFetch)
	}
	// Settled at the query's timestamp, then read there: whatever committed
	// below it is here to be read, and nothing above it is.
	if err := s.settle(ctx, req.GetPid(), req.GetReadTs()); err != nil {
		return nil, err
	}

	out := &FetchVertexMetaResponse{
		Vertices: make([]*VertexMetaPb, 0, len(req.GetVids())),
	}
	for _, vid := range req.GetVids() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, err := s.vertexMeta(req, vid)
		if err != nil {
			// Reported, never returned as a bare vertex. An empty answer is
			// a valid answer here — a vertex really can have no properties
			// and none of the tested labels — so a failure that arrives as
			// one is invisible, and for labels it silently removes rows.
			return nil, status.Errorf(codes.Internal,
				"rpc: vertex metadata for %d in partition %d: %v", vid, req.GetPid(), err)
		}
		// Every requested vertex comes back, present or not. Omitting one
		// would be indistinguishable from a dropped response.
		out.Vertices = append(out.Vertices, v)
	}
	return out, nil
}

func (s *ExpansionService) vertexMeta(req *FetchVertexMetaRequest, vid uint64) (*VertexMetaPb, error) {
	pid := req.GetPid()
	exists, err := s.local.VertexExists(req.GetReadTs(), pid, vid)
	if err != nil {
		return nil, err
	}
	v := &VertexMetaPb{Vid: vid, Exists: exists}
	if !exists {
		// has_labels stays positional even for an absent vertex, so the
		// caller can index it without checking exists first.
		v.HasLabels = make([]bool, len(req.GetLabels()))
		return v, nil
	}

	for _, p := range req.GetProps() {
		raw, ok, err := s.local.VertexProp(req.GetReadTs(), pid, vid, uint16(p))
		if err != nil {
			return nil, err
		}
		if !ok {
			// An unset property is simply absent. Cypher cannot tell an
			// explicit null from an unset property, and the caller already
			// turns a missing entry into Null.
			continue
		}
		// Copied: Badger reuses the buffers an iterator or Get hands back,
		// and this one outlives the transaction it came from.
		v.Props = append(v.Props, &PropertyPb{Prop: p, Value: append([]byte(nil), raw...)})
	}

	v.HasLabels = make([]bool, len(req.GetLabels()))
	for i, l := range req.GetLabels() {
		has, err := s.local.VertexHasLabel(req.GetReadTs(), pid, vid, uint16(l))
		if err != nil {
			return nil, err
		}
		v.HasLabels[i] = has
	}
	return v, nil
}
