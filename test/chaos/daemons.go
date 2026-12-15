//go:build chaos || boltgate

package chaos

import (
	"context"
	"net/http"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// DaemonOptions describes a cluster of real triegraphd storage daemons,
// each serving Bolt.
type DaemonOptions struct {
	// Nodes and Parts are the storage node and partition counts.
	Nodes, Parts int
	// Placement, when set, is each partition's voters; otherwise every
	// node votes in every partition. A node's Cypher CREATEs take ids from
	// its lowest hosted partition, so placement is what puts a Cypher
	// workload's vertices in more than one partition.
	Placement map[uint32][]uint64
	// Replicas is the voter count PD's replica policy keeps per
	// partition; 0 takes Nodes. It must match Placement, or PD starts
	// moving replicas as soon as the stores heartbeat.
	Replicas int
	// Ranges, when set, are the partitions' bootstrap ranges (one per
	// partition); otherwise the keyspace is cut into equal slices.
	Ranges []kv.VIDRange
	// Tags are build tags for the daemon binary (crashpoints).
	Tags []string
	// Env adds environment variables per node.
	Env func(id uint64) []string
}

// Daemons is a supervised managed cluster of triegraphd processes with a
// three-node PD beside it. Every node is a Raft member linked to PD and
// serves Bolt at BoltAddr.
type Daemons struct {
	*Supervisor
	PD *Supervisor
}

// StartDaemons brings the cluster up and returns once every process is
// spawned; WaitServing says when each answers queries.
//
// managed_store is explicit (true) in every node's config: a fresh
// multi-node directory refuses to start without it.
func StartDaemons(t *testing.T, o DaemonOptions) *Daemons {
	t.Helper()
	replicas := o.Replicas
	if replicas == 0 {
		replicas = o.Nodes
	}
	pdc := StartPDFor(t, 3, replicas)
	pdc.WaitReady(t)

	s := &Supervisor{
		bin:       BuildDaemonTags(t, append(append([]string(nil), o.Tags...), storageTags...)...),
		specs:     map[uint64]NodeSpec{},
		procs:     map[uint64]*exec.Cmd{},
		expected:  map[*exec.Cmd]bool{},
		done:      map[*exec.Cmd]chan struct{}{},
		dir:       t.TempDir(),
		role:      "storage",
		cfgFlag:   "--cluster-config",
		parts:     o.Parts,
		managed:   true,
		placement: o.Placement,
		env:       o.Env,
	}
	for i := 1; i <= o.Nodes; i++ {
		id := uint64(i)
		s.ids = append(s.ids, id)
		s.specs[id] = s.makeSpec(t, id)
	}
	backends := map[uint64]string{}
	for id, spec := range s.specs {
		backends[id] = spec.BindAddr
	}
	s.proxy = NewLinkProxy(t, backends, s.ids)
	for _, id := range s.ids {
		s.writeConfig(t, id, s.ids)
	}
	// The directory, with ranges, before any daemon's own bootstrap (which
	// carries none, and is then ignored as a repeat).
	bootstrapPD(t, pdc, s.ids, s.partitions(), o.Placement, o.Ranges)
	s.extraArgs = func(id uint64) []string {
		return []string{"--pd", pdc.AddrList(), "--bolt", s.specs[id].BoltAddr}
	}
	for _, id := range s.ids {
		s.spawn(t, id)
	}
	t.Cleanup(s.StopAll)
	s.keepLogsOnFailure(t)
	return &Daemons{Supervisor: s, PD: pdc}
}

// BoltAddr is where node id serves Bolt.
func (s *Supervisor) BoltAddr(id uint64) string { return s.specs[id].BoltAddr }

// Serving reports whether node id answers /readyz: linked to PD and
// listening on Bolt.
func (s *Supervisor) Serving(id uint64, d time.Duration) bool {
	cl := &http.Client{Timeout: d}
	resp, err := cl.Get("http://" + s.specs[id].HTTPAddr + "/readyz")
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode == http.StatusOK
}

// WaitServing blocks until every live node is Serving, explaining the
// first that is not before failing.
func (s *Supervisor) WaitServing(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for _, id := range s.Alive() {
		for !s.Serving(id, time.Second) {
			if time.Now().After(deadline) || !s.Running(id) {
				s.explainUnready(t, id)
				t.Fatalf("node %d never started serving", id)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// PDAddrs is the PD cluster's id-to-address map, for a client.
func (d *Daemons) PDAddrs() map[uint64]string {
	addrs := map[uint64]string{}
	for _, id := range d.PD.AllIDs() {
		addrs[id] = d.PD.specs[id].BindAddr
	}
	return addrs
}

// bootstrapPD publishes the storage topology so the directory can route:
// every node a voter of every partition, unless placement names a
// partition's voters.
func bootstrapPD(t *testing.T, pdc *Supervisor, stores []uint64, parts int,
	placement map[uint32][]uint64, ranges []kv.VIDRange) {
	t.Helper()
	addrs := map[uint64]string{}
	for _, id := range pdc.AllIDs() {
		addrs[id] = pdc.specs[id].BindAddr
	}
	cli, err := pd.NewClient(addrs, pd.ClientOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("pd client: %v", err)
	}
	defer func() { _ = cli.Close() }()

	req := &rpc.BootstrapRequest{}
	for _, id := range stores {
		req.Stores = append(req.Stores, &rpc.StorePb{
			Id: id, Addr: "node-" + strconv.FormatUint(id, 10),
		})
	}
	for p := 0; p < parts; p++ {
		r := shardBounds(p, parts)
		if p < len(ranges) {
			r = ranges[p]
		}
		voters := stores
		if v, ok := placement[uint32(p+1)]; ok {
			voters = v
		}
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id: uint32(p + 1), Voters: append([]uint64(nil), voters...),
			RangeLo: r.Lo, RangeHi: r.Hi,
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err := cli.Bootstrap(ctx, req); err == nil {
			return
		} else if time.Now().After(deadline) {
			t.Fatalf("bootstrap PD: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// shardBounds splits the keyspace into contiguous slices, matching what
// test/cluster's harness does so the two agree on where a boundary is.
func shardBounds(i, parts int) kv.VIDRange {
	step := (^uint64(0)) / uint64(parts)
	lo := step * uint64(i)
	hi := lo + step
	if i == parts-1 {
		hi = ^uint64(0)
	}
	return kv.VIDRange{Lo: lo, Hi: hi}
}
