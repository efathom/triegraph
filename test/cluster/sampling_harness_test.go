package clustertest

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
	"triegraph/internal/server"
)

// SamplingCluster is a Cluster with the Sampling service on every node,
// bound to a Serving over that node and routed through a bootstrapped PD.
type SamplingCluster struct {
	*Cluster
	PD       *PDCluster
	services map[uint64]*sampling.Service
	servings map[uint64]*server.Serving
	// ringBytes is WithDeltaRingBytes, kept for the Serving a Restart binds.
	ringBytes map[uint64]int
}

// StartWithSampling is Start plus a PD (bootstrapped for `parts`), and the
// sampling service registered on every node and bound once the node is
// up -- the same order the daemon does it in, because the gRPC server
// starts inside cluster.Open and a service registered after that is a
// missing one.
func StartWithSampling(t *testing.T, nodes, parts int, opts ...Option) *SamplingCluster {
	t.Helper()
	var o startOptions
	for _, opt := range opts {
		opt(&o)
	}
	ranges := o.ranges
	if ranges == nil {
		ranges = make([]kv.VIDRange, parts)
		for i := range ranges {
			ranges[i] = ShardBounds(i, parts)
		}
	}
	p := StartPD(t, nodes)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	req := bootstrapRanges(ranges, nil)
	for _, part := range req.Partitions {
		if v, ok := o.placement[part.Id]; ok {
			part.Voters = v // PD's directory must agree with where the groups are
		}
	}
	if _, err := p.Client().Bootstrap(ctx, req); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	sc := &SamplingCluster{PD: p, services: map[uint64]*sampling.Service{}, servings: map[uint64]*server.Serving{},
		ringBytes: o.ringBytes}
	opts = append(opts, WithPD(p), WithServices(func(id uint64) []func(*grpc.Server, *cluster.Node) {
		return []func(*grpc.Server, *cluster.Node){
			func(gs *grpc.Server, _ *cluster.Node) {
				svc := sampling.NewService(sampling.Options{Self: id})
				svc.Register(gs)
				sc.services[id] = svc
			},
		}
	}))
	sc.Cluster = Start(t, nodes, parts, opts...)
	for id, n := range sc.nodes {
		sc.bind(id, n)
	}
	t.Cleanup(func() {
		for _, s := range sc.servings {
			s.Close()
		}
	})
	return sc
}

// bind attaches a Serving over n to the service registered on it.
func (sc *SamplingCluster) bind(id uint64, n *cluster.Node) {
	// A tiny rebuild interval so a test may refresh at will; the daemon's
	// default is 30 s.
	serving := server.NewServing(n, sc.PD.Client(), server.ServingOptions{MinRebuildInterval: time.Nanosecond,
		DeltaRingBytes: sc.ringBytes[id]})
	sc.servings[id] = serving
	sc.services[id].Bind(sampling.Binding{
		Local: serving, Router: sampling.NewPDRouter(sc.PD.Client(), id),
		Peer: func(node uint64) (rpc.SamplingClient, error) {
			peer, err := n.Peers().Peer(node)
			if err != nil {
				return nil, err
			}
			return peer.Sampling(), nil
		},
		Features: serving, Deltas: serving,
	})
}

// Restart reopens a killed node the way the daemon boots one: linked to PD
// (a managed store's writes and closes need its timestamps; Cluster.open
// links it) and with a fresh Serving bound to the sampling service its new gRPC server
// registered. Cluster.Restart alone would leave that service unbound.
func (sc *SamplingCluster) Restart(t *testing.T, id uint64) {
	t.Helper()
	if s := sc.servings[id]; s != nil {
		s.Close()
	}
	sc.Cluster.Restart(t, id) // linked to PD as it opens
	sc.bind(id, sc.nodes[id])
}

// Addr is the gRPC address of a node.
func (sc *SamplingCluster) Addr(id uint64) string { return sc.cfgs[id].Addr }

// Serving is the sampling-side node state on one node.
func (sc *SamplingCluster) Serving(id uint64) *server.Serving { return sc.servings[id] }

// RefreshAllSnapshots rebuilds every hosted partition's Ring on every node,
// so a sample after a write sees it -- on every node, not only the one
// that took the write: a follower is refreshed only once it has applied
// what the leader has, or its snapshot would miss the last few writes and
// a sample coordinated there would be short.
func (sc *SamplingCluster) RefreshAllSnapshots(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, pid := range sc.parts {
		leader := sc.LeaderID(pid)
		if leader == 0 {
			sc.WaitForLeader(t, pid)
			leader = sc.LeaderID(pid)
		}
		want := sc.AppliedIndex(t, leader, pid)
		Eventually(t, fmt.Sprintf("every replica of partition %d to apply through %d", pid, want), func() bool {
			for id, n := range sc.nodes {
				if !slices.Contains(n.Partitions(), pid) {
					continue
				}
				if sc.AppliedIndex(t, id, pid) < want {
					return false
				}
			}
			return true
		})
	}
	for id, s := range sc.servings {
		n, ok := sc.nodes[id]
		if !ok {
			continue
		}
		for _, pid := range n.Partitions() {
			if _, err := s.Refresh(ctx, pid); err != nil {
				t.Fatalf("refresh partition %d on node %d: %v", pid, id, err)
			}
		}
	}
}
