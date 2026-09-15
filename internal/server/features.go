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

// buildGroups (re)builds every feature group for pid from its KindVector
// properties as of the snapshot just built. A group is any property whose
// values are vectors; its name is the property's name. Caller holds
// p.building.
//
// One scan over the partition's property rows. That reads every property
// of every vertex, not only the vectors -- there is no per-property
// keyspace to seek to -- so it costs what a rebuild costs, and it runs
// only when a rebuild does.
func (s *Serving) buildGroups(p *servedPartition) error {
	n := p.node
	pid := n.PID()
	gen := uint64(time.Now().UnixNano())
	byProp := map[uint16][]features.Row{}
	dtypes := map[uint16]exec.VecDType{}
	dims := map[uint16]int{}
	err := s.cn.Store().ViewAt(n.SnapshotTS(), func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagVertexProp), func(k, v []byte) error {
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
		name := n.Catalog().PropName(prop)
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
	p.groups = built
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
// partition, and the catalog is per partition, so nothing local can tell
// an empty group from a wrong name. Refs answers with an empty ref; Bytes
// fails only when no routed partition has the group. The caller releases
// a non-nil group.
func (s *Serving) group(ctx context.Context, pid uint32, name string) (*features.Group, error) {
	if _, err := s.ensureSnapshot(ctx, pid); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.parts[pid].groups[name]
	if g != nil && !g.Acquire() {
		// Closed between the swap and here: only Serving.Close does that.
		return nil, errors.New("server: serving is closed")
	}
	return g, nil
}

// Refs implements sampling.FeatureSource: one gathered span per call,
// held -- with the group's mapping -- until release.
func (s *Serving) Refs(ctx context.Context, pid uint32, group string, vids []uint64) (*rpc.FeatureRef, func(), error) {
	g, err := s.group(ctx, pid, group)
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
func (s *Serving) routeLocal(ctx context.Context, vids []uint64) (map[uint32][]uint64, error) {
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
	for _, v := range vids {
		p, err := d.Route(v)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(hosted, p.ID) {
			return nil, fmt.Errorf("%w: vertex %d is in partition %d", sampling.ErrFeaturesRemote, v, p.ID)
		}
		out[p.ID] = append(out[p.ID], v)
	}
	return out, nil
}

// Bytes implements sampling.FeatureSource: the rows themselves, in blocks
// of at most featureBlockBytes, partition by partition.
func (s *Serving) Bytes(ctx context.Context, group string, vids []uint64, emit func(*rpc.FeatureBlock) error) (err error) {
	byPID, err := s.routeLocal(ctx, vids)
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
		g, err := s.group(ctx, pid, group)
		if err != nil {
			return err
		}
		if g == nil {
			continue
		}
		found = true
		if err := s.streamGroup(g, byPID[pid], emit); err != nil {
			g.Release()
			return err
		}
		g.Release()
	}
	return nil
}

// streamGroup emits want's rows of g in blocks of at most featureBlockBytes.
func (s *Serving) streamGroup(g *features.Group, want []uint64, emit func(*rpc.FeatureBlock) error) error {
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
		}); err != nil {
			return err
		}
	}
	return nil
}
