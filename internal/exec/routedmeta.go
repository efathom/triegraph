package exec

import (
	"context"
	"fmt"

	"triegraph/internal/rpc"
)

// LocalMeta reads vertex metadata from a partition this node serves.
//
// Its method set is identical to rpc.LocalStore's metadata half, and that
// is deliberate rather than an oversight: rpc.LocalStore is what a SERVER
// needs to answer a peer, exec.LocalMeta is what a CLIENT needs to skip the
// network for its own partitions. cluster.Node satisfies both, the two
// evolve for different reasons, and neither package should import the
// other's. M2-7 made the same split for adjacency (rpc.LocalStore against
// exec.LocalSources).
type LocalMeta interface {
	VertexExists(ts uint64, pid uint32, vid uint64) (bool, error)
	// VertexProp returns a property's stored bytes in EncodeValue's
	// encoding. ok is false when it is unset.
	VertexProp(ts uint64, pid uint32, vid uint64, prop uint16) ([]byte, bool, error)
	VertexHasLabel(ts uint64, pid uint32, vid uint64, label uint16) (bool, error)
}

// MetaKeys is every attribute the query mentions.
//
// The whole set, not the one attribute in hand: a fetch that asked for one
// property at a time would miss the cache on every column of every row, and
// the cache is what makes a per-attribute interface survive a network.
type MetaKeys struct {
	Props  []uint16
	Labels []uint16
}

// Empty reports that the query reads no vertex attributes at all, in which
// case no metadata source is needed.
func (k MetaKeys) Empty() bool { return len(k.Props) == 0 && len(k.Labels) == 0 }

// MetaFetcher resolves vertex metadata wherever the vertex lives, caching
// what it learns for the life of the query.
type MetaFetcher struct {
	ctx   context.Context
	loc   Locator
	dial  Dialer
	local LocalMeta
	keys  MetaKeys
	cache *MetaCache
	// readTS is the query's read timestamp, which a remote partition is
	// settled at before it answers. See SetReadTS.
	readTS uint64
}

func NewMetaFetcher(ctx context.Context, loc Locator, dial Dialer, local LocalMeta,
	keys MetaKeys, cache *MetaCache) *MetaFetcher {
	return &MetaFetcher{ctx: ctx, loc: loc, dial: dial, local: local,
		keys: keys, cache: cache}
}

// SetReadTS fixes the timestamp every partition's metadata is read at,
// locally and remotely; the nodes serving remote partitions settle at it
// before answering. Zero is latest and settles nothing.
func (f *MetaFetcher) SetReadTS(ts uint64) { f.readTS = ts }

// Lookup returns a vertex's metadata, fetching it if it is not cached.
func (f *MetaFetcher) Lookup(vid uint64) (VertexMeta, error) {
	if m, ok := f.cache.Get(vid); ok {
		return m, nil
	}
	if err := f.Fetch([]uint64{vid}); err != nil {
		return VertexMeta{}, err
	}
	m, _ := f.cache.Get(vid)
	return m, nil
}

// Fetch resolves a batch of vertices, one request per partition.
//
// Vertices already cached are skipped, so a prefetch that overlaps a
// previous one costs nothing.
func (f *MetaFetcher) Fetch(vids []uint64) error {
	byPID := map[uint32]*metaGroup{}
	for _, vid := range vids {
		if _, ok := f.cache.Get(vid); ok {
			continue
		}
		l, err := f.loc.Locate(vid)
		if err != nil {
			// NOT a null property or an absent label. A vertex nothing owns
			// means the directory and reality disagree, and answering
			// `false` here does not blank a column — it removes the row.
			return fmt.Errorf("exec: route vertex %d: %w", vid, err)
		}
		g, ok := byPID[l.PID]
		if !ok {
			g = &metaGroup{loc: l}
			byPID[l.PID] = g
		}
		g.vids = append(g.vids, vid)
	}
	for _, g := range byPID {
		if err := f.fetchGroup(g); err != nil {
			return err
		}
	}
	return nil
}

type metaGroup struct {
	loc  Location
	vids []uint64
}

func (f *MetaFetcher) fetchGroup(g *metaGroup) error {
	if g.loc.Local {
		return f.fetchLocal(g)
	}
	cl, err := f.dial.Expansion(g.loc.Node)
	if err != nil {
		return fmt.Errorf("exec: reach node %d: %w", g.loc.Node, err)
	}
	return f.fetchRemote(cl, g)
}

func (f *MetaFetcher) fetchLocal(g *metaGroup) error {
	for _, vid := range g.vids {
		exists, err := f.local.VertexExists(f.readTS, g.loc.PID, vid)
		if err != nil {
			return fmt.Errorf("exec: vertex %d in partition %d: %w", vid, g.loc.PID, err)
		}
		m := VertexMeta{
			Exists: exists,
			Props:  make(map[uint16]Value, len(f.keys.Props)),
			Labels: make(map[uint16]bool, len(f.keys.Labels)),
		}
		if exists {
			for _, p := range f.keys.Props {
				raw, ok, err := f.local.VertexProp(f.readTS, g.loc.PID, vid, p)
				if err != nil {
					return fmt.Errorf("exec: property %d of vertex %d: %w", p, vid, err)
				}
				if !ok {
					m.Props[p] = Null()
					continue
				}
				v, err := DecodeValue(raw)
				if err != nil {
					return fmt.Errorf("exec: property %d of vertex %d: %w", p, vid, err)
				}
				m.Props[p] = v
			}
			for _, l := range f.keys.Labels {
				has, err := f.local.VertexHasLabel(f.readTS, g.loc.PID, vid, l)
				if err != nil {
					return fmt.Errorf("exec: label %d of vertex %d: %w", l, vid, err)
				}
				m.Labels[l] = has
			}
		}
		f.cache.Merge(vid, m)
	}
	return nil
}

func (f *MetaFetcher) fetchRemote(cl rpc.ExpansionClient, g *metaGroup) error {
	props := make([]uint32, 0, len(f.keys.Props))
	for _, p := range f.keys.Props {
		props = append(props, uint32(p))
	}
	labels := make([]uint32, 0, len(f.keys.Labels))
	for _, l := range f.keys.Labels {
		labels = append(labels, uint32(l))
	}

	// The server caps a batch; split rather than fail, because the caller's
	// block size is a performance choice and the cap is a safety one.
	for start := 0; start < len(g.vids); start += rpc.MaxVertexMetaFetch {
		end := min(start+rpc.MaxVertexMetaFetch, len(g.vids))
		chunk := g.vids[start:end]
		ctx, cancel := unaryCallCtx(f.ctx)
		resp, err := cl.FetchVertexMeta(ctx, &rpc.FetchVertexMetaRequest{
			Pid: g.loc.PID, Vids: chunk, Props: props, Labels: labels, ReadTs: f.readTS,
		})
		cancel()
		if err != nil {
			return fmt.Errorf("exec: vertex metadata from partition %d on node %d: %w",
				g.loc.PID, g.loc.Node, err)
		}
		if msg := resp.GetError(); msg != "" {
			return fmt.Errorf("exec: vertex metadata from partition %d: %s", g.loc.PID, msg)
		}
		seen := make(map[uint64]struct{}, len(chunk))
		for _, v := range resp.GetVertices() {
			m := VertexMeta{
				Exists: v.GetExists(),
				Props:  make(map[uint16]Value, len(f.keys.Props)),
				Labels: make(map[uint16]bool, len(f.keys.Labels)),
			}
			if v.GetExists() {
				// Every REQUESTED property gets an entry. A property the
				// server omitted is unset, and recording that as an
				// explicit Null is what stops the next operator refetching
				// it — see MetaCache's "absence is a real answer".
				for _, p := range f.keys.Props {
					m.Props[p] = Null()
				}
				for _, pb := range v.GetProps() {
					val, err := DecodeValue(pb.GetValue())
					if err != nil {
						return fmt.Errorf("exec: property %d of vertex %d: %w",
							pb.GetProp(), v.GetVid(), err)
					}
					m.Props[uint16(pb.GetProp())] = val
				}
				// has_labels is positional against the request.
				has := v.GetHasLabels()
				for i, l := range f.keys.Labels {
					m.Labels[l] = i < len(has) && has[i]
				}
			}
			seen[v.GetVid()] = struct{}{}
			f.cache.Merge(v.GetVid(), m)
		}
		// A vertex the server did not answer for would fall back to a
		// per-vertex fetch and loop. Fail instead.
		for _, vid := range chunk {
			if _, ok := seen[vid]; !ok {
				return fmt.Errorf(
					"exec: partition %d answered a metadata fetch without vertex %d",
					g.loc.PID, vid)
			}
		}
	}
	return nil
}

// RoutedPropertySource reads a property wherever its vertex lives.
type RoutedPropertySource struct{ f *MetaFetcher }

var _ PropertySource = (*RoutedPropertySource)(nil)

func NewRoutedPropertySource(f *MetaFetcher) *RoutedPropertySource {
	return &RoutedPropertySource{f: f}
}

func (s *RoutedPropertySource) Prop(vid uint64, prop uint16) (Value, error) {
	m, err := s.f.Lookup(vid)
	if err != nil {
		return Null(), err
	}
	v, ok := m.Props[prop]
	if !ok {
		// The query did not declare this property, so the fetch never asked
		// for it. That is a planner bug, not a null: silently returning
		// Null would make a mis-collected key set look like sparse data.
		return Null(), fmt.Errorf(
			"exec: property %d of vertex %d was not among the query's declared properties",
			prop, vid)
	}
	return v, nil
}

// RoutedLabelSource answers a label check wherever the vertex lives.
type RoutedLabelSource struct{ f *MetaFetcher }

var _ LabelSource = (*RoutedLabelSource)(nil)

func NewRoutedLabelSource(f *MetaFetcher) *RoutedLabelSource {
	return &RoutedLabelSource{f: f}
}

func (s *RoutedLabelSource) HasLabel(vid uint64, label uint16) (bool, error) {
	m, err := s.f.Lookup(vid)
	if err != nil {
		return false, err
	}
	if !m.Exists {
		// The vertex is not in the partition the directory named. Not
		// `false`: a false label check drops the row, so a routing
		// disagreement would silently shrink the result set.
		return false, fmt.Errorf(
			"exec: vertex %d was not found in the partition that owns it", vid)
	}
	has, ok := m.Labels[label]
	if !ok {
		return false, fmt.Errorf(
			"exec: label %d of vertex %d was not among the query's declared labels",
			label, vid)
	}
	return has, nil
}
