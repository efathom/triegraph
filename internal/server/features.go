package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/features"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
)

// featureBlockBytes bounds one FeatureBlock's tensor: under the transport's
// message cap with room for the vid column and framing.
const featureBlockBytes = 4 << 20

var _ sampling.FeatureSource = (*Serving)(nil)

// featuresDir is where a partition's group files go.
func (s *Serving) featuresDir() string {
	if s.opts.FeaturesDir != "" {
		return s.opts.FeaturesDir
	}
	return filepath.Join(s.cn.DataDir(), "features")
}

// groupCheckEvery is how many property rows buildGroups scans between
// checks of its context.
const groupCheckEvery = 4096

// buildGroups (re)builds every feature group for pid from its KindVector
// properties as of the snapshot just built. A group is any property whose
// values are vectors; its name is the property's name. Caller holds
// p.building.
//
// One scan over the partition's property rows. That reads every property
// of every vertex, not only the vectors -- there is no per-property
// keyspace to seek to -- so it costs what a rebuild costs, and it runs
// only when a rebuild does. It stops with ctx, checked every
// groupCheckEvery rows, so Close does not wait out a whole scan.
func (s *Serving) buildGroups(ctx context.Context, p *servedPartition) error {
	n := p.node
	pid := n.PID()
	gen := uint64(time.Now().UnixNano())
	ts := n.SnapshotTS()
	byProp := map[uint16][]features.Row{}
	dtypes := map[uint16]exec.VecDType{}
	dims := map[uint16]int{}
	seen := 0
	err := s.cn.Store().ViewAt(ts, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagVertexProp), func(k, v []byte) error {
			if seen%groupCheckEvery == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			seen++
			if len(k) != kv.PropKeyLen || len(v) == 0 || v[0] != exec.VectorTag {
				return nil
			}
			val, err := exec.DecodeValue(v)
			if err != nil {
				return nil // a malformed row is not a feature; the query path reports it
			}
			dt, d, data, ok := val.AsVector()
			if !ok {
				return nil
			}
			vid, _ := kv.OwnerVID(k)
			prop := binary.BigEndian.Uint16(k[len(k)-2:])
			if prev, seen := dims[prop]; seen && (prev != d || dtypes[prop] != dt) {
				return fmt.Errorf("server: partition %d property %d: vertex %d has a %d-dim vector, others have %d",
					pid, prop, vid, d, prev)
			}
			byProp[prop] = append(byProp[prop], features.Row{VID: vid, Data: slices.Clone(data)})
			dtypes[prop], dims[prop] = dt, d
			return nil
		})
	})
	if err != nil {
		return err
	}
	built := map[string]*features.Group{}
	fail := func(err error) error {
		for _, g := range built {
			_ = g.Close()
			_ = os.Remove(g.Path())
		}
		return err
	}
	for prop, rows := range byProp {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		// An unreachable registry fails the build (the caller's request
		// errors and the next one rebuilds); skipping the property would
		// publish a generation without its group, served as empty.
		name, err := n.Catalog().PropNameErr(prop)
		if err != nil {
			return fail(err)
		}
		if name == "" {
			continue
		}
		g, err := features.Build(s.featuresDir(), pid, name, gen, rows, dtypes[prop], dims[prop])
		if err != nil {
			return fail(err)
		}
		built[name] = g
	}
	s.mu.Lock()
	old := p.groups
	p.groups, p.groupsTS = built, ts
	s.mu.Unlock()
	// The previous generation goes now, along with any file a previous
	// process left for this partition. A sidecar that still maps an old
	// file keeps its bytes (an unlinked file lives until unmapped); one
	// that opens it by path finds the generation in the ref gone, which
	// is what tells it to refresh. Pinning generations across a refresh
	// is the client spec's business.
	for _, g := range old {
		_ = g.Close()
	}
	keep := map[string]bool{}
	for _, g := range built {
		keep[g.Path()] = true
	}
	stale, _ := filepath.Glob(filepath.Join(s.featuresDir(), fmt.Sprintf("%d-*.arena", pid)))
	for _, path := range stale {
		if !keep[path] {
			_ = os.Remove(path)
		}
	}
	return nil
}

// group returns pid's group by name with a reference taken, once its
// snapshot exists; nil when this partition holds no vector rows under that
// name. That is not an error here: a label can be absent from a
// partition, and a group nobody has written yet is indistinguishable
// from a wrong name until something does. Refs answers with an empty ref; Bytes
// fails only when no routed partition has the group. The caller releases
// a non-nil group. ts is the snapshot the group was read at.
func (s *Serving) group(ctx context.Context, pid uint32, name string) (g *features.Group, ts uint64, err error) {
	if _, err := s.ensureSnapshot(ctx, pid); err != nil {
		return nil, 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.parts[pid]
	g = p.groups[name]
	if g != nil && !g.Acquire() {
		// Closed between the swap and here: only Serving.Close does that.
		return nil, 0, errors.New("server: serving is closed")
	}
	return g, p.groupsTS, nil
}

// Refs implements sampling.FeatureSource: one gathered span per call,
// held -- with the group's mapping -- until release.
func (s *Serving) Refs(ctx context.Context, pid uint32, group string, vids []uint64) (*rpc.FeatureRef, func(), error) {
	g, _, err := s.group(ctx, pid, group)
	if err != nil {
		return nil, nil, err
	}
	if g == nil {
		return &rpc.FeatureRef{PartitionId: pid, Group: group}, func() {}, nil
	}
	off, length, missing, releaseSpan, err := g.Gather(vids)
	if err != nil {
		g.Release()
		if errors.Is(err, features.ErrScratchFull) {
			err = fmt.Errorf("%w: %v", sampling.ErrFeaturesBusy, err)
		}
		return nil, nil, err
	}
	release := func() {
		releaseSpan()
		g.Release()
	}
	present := vids
	if len(missing) > 0 {
		present = make([]uint64, 0, len(vids)-len(missing))
		for _, v := range vids {
			if g.Has(v) {
				present = append(present, v)
			}
		}
	}
	return &rpc.FeatureRef{
		PartitionId: pid, Group: group, Generation: g.Generation(),
		Offset: off, Length: length, Dtype: rpc.DType(g.DType()),
		Rows: uint32(len(present)), Dims: uint32(g.Dims()), Vids: sampling.EncodeVIDs(present),
	}, release, nil
}

// routeLocal buckets vids by the partition that holds them here. Through
// PD's directory when there is one; a node with no PD and exactly one
// partition needs no directory to know where everything is.
//
// A vid whose partition is not hosted here, or that has left the range the
// partition owns now (it split after the caller read the directory; the
// old partition's rows still contain the vid until its next rebuild), is
// not served: it wraps ErrFeaturesMoved for a peer, who re-resolves, and
// ErrFeaturesRemote otherwise. Serving it would hand back a stale row
// under the old partition's name.
func (s *Serving) routeLocal(ctx context.Context, vids []uint64, peer bool) (map[uint32][]uint64, error) {
	hosted := s.cn.Partitions()
	out := map[uint32][]uint64{}
	if s.pc == nil {
		if len(hosted) != 1 {
			return nil, errors.New("server: no PD directory to route feature requests with")
		}
		out[hosted[0]] = vids
		return out, nil
	}
	d, err := s.pc.Directory(ctx)
	if err != nil {
		return nil, err
	}
	notHere := sampling.ErrFeaturesRemote
	if peer {
		notHere = sampling.ErrFeaturesMoved
	}
	ranges := map[uint32]*kv.VIDRange{}
	for _, v := range vids {
		p, err := d.Route(v)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(hosted, p.ID) {
			return nil, fmt.Errorf("%w: vertex %d is in partition %d", notHere, v, p.ID)
		}
		r, seen := ranges[p.ID]
		if !seen {
			if cur, ok := s.Range(p.ID); ok {
				r = &cur
			}
			ranges[p.ID] = r
		}
		if r != nil && !r.Contains(v) {
			return nil, fmt.Errorf("%w: vertex %d is outside partition %d's range [%d,%d)",
				notHere, v, p.ID, r.Lo, r.Hi)
		}
		out[p.ID] = append(out[p.ID], v)
	}
	return out, nil
}

// Bytes implements sampling.FeatureSource: the rows themselves, in blocks
// of at most featureBlockBytes, partition by partition in ascending order.
func (s *Serving) Bytes(ctx context.Context, group string, vids []uint64, peer bool, emit func(*rpc.FeatureBlock) error) (err error) {
	byPID, err := s.routeLocal(ctx, vids, peer)
	if err != nil {
		return err
	}
	pids := make([]uint32, 0, len(byPID))
	for pid := range byPID {
		pids = append(pids, pid)
	}
	slices.Sort(pids)
	found := false
	defer func() {
		if !found && err == nil {
			err = fmt.Errorf("%w: no partition on this node has %q", sampling.ErrNoFeatureGroup, group)
		}
	}()
	for _, pid := range pids {
		g, ts, err := s.group(ctx, pid, group)
		if err != nil {
			return err
		}
		if g == nil {
			continue
		}
		found = true
		if err := s.streamGroup(g, pid, ts, byPID[pid], emit); err != nil {
			g.Release()
			return err
		}
		g.Release()
	}
	return nil
}

// streamGroup emits want's rows of g in blocks of at most featureBlockBytes.
func (s *Serving) streamGroup(g *features.Group, pid uint32, ts uint64, want []uint64, emit func(*rpc.FeatureBlock) error) error {
	width := g.Dims() * g.DType().Width()
	perBlock := max(featureBlockBytes/width, 1)
	for len(want) > 0 {
		chunk := want[:min(perBlock, len(want))]
		want = want[len(chunk):]
		tensor := make([]byte, 0, len(chunk)*width)
		present := make([]uint64, 0, len(chunk))
		for _, v := range chunk {
			if r, ok := g.Row(v); ok {
				tensor = append(tensor, r...)
				present = append(present, v)
			}
		}
		if len(present) == 0 {
			continue
		}
		if err := emit(&rpc.FeatureBlock{
			Tensor: tensor, Dtype: rpc.DType(g.DType()), Rows: uint32(len(present)),
			Dims: uint32(g.Dims()), Vids: sampling.EncodeVIDs(present),
			PartitionId: pid, SnapshotTs: ts,
		}); err != nil {
			return err
		}
	}
	return nil
}
