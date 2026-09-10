package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/pd"
	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// ControlPlane is everything a run takes from PD: a read timestamp, and one
// directory snapshot.
//
// An interface rather than *pd.Client because those two calls are the whole
// dependency, and saying so is worth more than the concrete type — it makes
// the run's coupling to the control plane two lines long and legible, and it
// lets the driver be tested against a cluster without standing up a PD quorum
// to answer two questions.
type ControlPlane interface {
	Timestamp(ctx context.Context) (uint64, error)
	RefreshDirectory(ctx context.Context) (*pd.Directory, error)
}

// *pd.Client is the real implementation.
var _ ControlPlane = (*pd.Client)(nil)

// PIERequest names one analytics run.
type PIERequest struct {
	// Algorithm and Version name a registry entry on every participating
	// node. A node that does not have the pair refuses the run rather than
	// answering from a different implementation.
	Algorithm string
	Version   uint32
	// Params is the algorithm's configuration, encoded with EncodeParams.
	Params []byte
	// MaxSupersteps bounds the run; 0 takes pie.Options' own default.
	MaxSupersteps uint64
	// TopK, when set, asks each fragment for only its best K values instead
	// of all of them, so the coordinator never holds one row per vertex.
	TopK *CollectTopK
	// RunID names the run. Empty takes a generated one. It is exposed so a
	// caller that retries can choose whether it is retrying the same run or
	// starting a new one — a retry reusing an id lands on nodes that may
	// still be holding the first attempt.
	RunID string
}

// CollectTopK is an ORDER BY ... LIMIT pushed into the collect.
type CollectTopK struct {
	K    int64
	Desc bool
}

// PIEResult is one run's answer, with the value type still encoded.
//
// Values are opaque bytes because the coordinator does not know S: it drives
// the barrier and never touches a vertex, which is the whole point. The
// caller holds the pie.Codec that produced them and is the one thing in the
// system that does know.
type PIEResult struct {
	Values     map[uint64][]byte
	Supersteps uint64
	Messages   int
	// Topology is where each partition's fragment actually ran.
	//
	// Reported because "which node served this" is not otherwise
	// recoverable, and it is the difference between analytics that landed
	// on learners and analytics that quietly fell back onto the voters it
	// exists to stay off. A caller measuring HTAP isolation has to be able
	// to tell those apart; without this it would measure the second and
	// report it as the first.
	Topology []*rpc.PartitionTopology
}

// RunPIE executes one PIE run across the cluster.
//
// The querying node is the coordinator: it takes the read timestamp,
// snapshots the directory, tells every participating node to open its
// fragments, and then does nothing but run the barrier. Vertex work happens
// on the node that owns the vertices.
//
// ctx bounds the whole run and is the ONLY bound: a stuck fragment surfaces
// as this deadline with the partition named. A coordinator crash fails the
// run and there is no resumption — a PIE run is a read, so nothing is left
// half-applied and the caller retries; the fragments learn of it from their
// node's reaper rather than from anything here.
func RunPIE(ctx context.Context, cn *cluster.Node, cp ControlPlane, local *PieService,
	req PIERequest) (PIEResult, error) {

	if local == nil {
		return PIEResult{}, fmt.Errorf("pie: this node has no PIE service; it cannot coordinate a run")
	}
	if _, err := Lookup(req.Algorithm, req.Version); err != nil {
		// Checked here as well as on every node, so a name this cluster has
		// never heard of fails before a single fragment is opened.
		return PIEResult{}, err
	}

	runID := req.RunID
	if runID == "" {
		runID = fmt.Sprintf("pie-%d-%d", cn.ID(), time.Now().UnixNano())
	}

	ts, err := cp.Timestamp(ctx)
	if err != nil {
		return PIEResult{}, fmt.Errorf("pie: run %q: read timestamp: %w", runID, err)
	}
	// ONE directory snapshot for the whole run, taken after the timestamp for
	// the ordering reason OpenFragment documents. Every fragment resolves
	// ownership and placement against this and nothing else: participants
	// that disagree about who owns what do not fail, they converge to a wrong
	// answer.
	dir, err := cp.RefreshDirectory(ctx)
	if err != nil {
		return PIEResult{}, fmt.Errorf("pie: run %q: directory: %w", runID, err)
	}
	topo, byNode, err := planRun(dir)
	if err != nil {
		return PIEResult{}, fmt.Errorf("pie: run %q: %w", runID, err)
	}

	// Teardown runs on every path. A node left holding a run holds its State,
	// its arena pins and its fragment views until the reaper gets to it, and
	// the reaper's timeout is minutes.
	started := make([]uint64, 0, len(byNode))
	defer func() {
		for _, node := range started {
			endRun(cn, local, node, runID)
		}
	}()

	// This node goes FIRST, always, and even when it hosts no partition of
	// its own. Its run is what creates the barrier every fragment reports to,
	// and a fragment that reports before the barrier exists is refused — so
	// starting the others first is a race that fails the run outright. An
	// empty partition list is ordinary here: PD's view of which node leads a
	// partition is always slightly behind, so the node coordinating a run is
	// frequently serving none of it.
	order := make([]uint64, 0, len(byNode)+1)
	order = append(order, cn.ID())
	for node := range byNode {
		if node != cn.ID() {
			order = append(order, node)
		}
	}

	for _, node := range order {
		start := &rpc.StartRunRequest{
			RunId: runID, Algorithm: req.Algorithm, Version: req.Version,
			Params: req.Params, Partitions: toUint32s(byNode[node]), Topology: topo,
			TsRead: ts, CoordinatorNode: cn.ID(), MaxSupersteps: req.MaxSupersteps,
		}
		if err := startRun(ctx, cn, local, node, start); err != nil {
			return PIEResult{}, fmt.Errorf("pie: run %q: starting node %d: %w", runID, node, err)
		}
		started = append(started, node)
	}

	// No wait here. Every fragment drives itself through the barrier, and the
	// coordinator's own run finishes the moment the barrier releases it --
	// which is strictly before a fragment on another node learns the same
	// thing. Collect is where the waiting belongs, because it waits on the
	// node it is collecting from.

	res := PIEResult{Values: map[uint64][]byte{}, Topology: topo}
	counted := map[uint64]bool{}
	for node, pids := range byNode {
		for _, pid := range pids {
			verts, vals, msgs, steps, err := collectPartition(ctx, cn, local, node, runID, pid, req.TopK)
			if err != nil {
				return PIEResult{}, fmt.Errorf("pie: run %q: collecting partition %d from node %d: %w",
					runID, pid, node, err)
			}
			for i, v := range verts {
				res.Values[v] = vals[i]
			}
			// messages and supersteps are the NODE's totals, repeated on
			// every one of its partitions' chunks. Adding them per partition
			// would multiply a node's boundary volume by how many partitions
			// it happens to host — which is invisible on a one-partition-per-
			// node fixture and wrong everywhere else.
			if !counted[node] {
				counted[node] = true
				res.Messages += msgs
			}
			// Supersteps is a max, not a sum: every fragment passes the same
			// barriers, so the counts agree and the max is the run's.
			if steps > res.Supersteps {
				res.Supersteps = steps
			}
		}
	}
	return res, nil
}

// planRun turns a directory snapshot into the run's topology and the
// partition-to-node assignment.
//
// A partition with no voters is SKIPPED rather than failing the run: a
// directory entry mid-creation has none yet and holds no rows, and refusing
// to run analytics because one partition is half-born would make every run
// fail during a split. That is the same judgement pdLocator.Partitions makes
// for a query's fan-out.
func planRun(dir *pd.Directory) ([]*rpc.PartitionTopology, map[uint64][]pie.PartitionID, error) {
	ids := make([]uint32, 0, len(dir.Partitions))
	for id := range dir.Partitions {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	topo := make([]*rpc.PartitionTopology, 0, len(ids))
	byNode := map[uint64][]pie.PartitionID{}
	for _, id := range ids {
		p := dir.Partitions[id]
		if len(p.Voters) == 0 || p.Range.Empty() {
			continue
		}
		node := analyticsTarget(p)
		topo = append(topo, &rpc.PartitionTopology{
			Partition: id, Node: node, RangeLo: p.Range.Lo, RangeHi: p.Range.Hi,
		})
		byNode[node] = append(byNode[node], pie.PartitionID(id))
	}
	if len(topo) == 0 {
		return nil, nil, fmt.Errorf("no partition in the directory can serve a run")
	}
	return topo, byNode, nil
}

// analyticsTarget picks the node that runs one partition's fragment.
//
// A LEARNER is preferred over any voter. That is the whole reason to
// attach one: analytics that reaches a voter is analytics that can slow
// the OLTP traffic the voters serve, and spec §7.5's claim that "W2/W3
// load physically cannot stall W1 commit quorum" is only true if the work
// actually lands off the voters.
//
// The fallback to a voter is not a nicety. A cluster with no learners
// configured must behave exactly as it did before, which is also what
// keeps every existing run and test meaningful.
//
// Both choices are deterministic — lowest id — so a retry of the same run
// asks the same nodes rather than reshuffling the topology underneath it.
func analyticsTarget(p pd.PartitionMeta) uint64 {
	if len(p.Learners) > 0 {
		ls := slices.Clone(p.Learners)
		slices.Sort(ls)
		return ls[0]
	}
	if p.Leader != 0 && p.HasVoter(p.Leader) {
		return p.Leader
	}
	// PD has not learned this partition's leader yet, which is the state
	// right after every election. Any voter can serve a read behind a
	// barrier, so pick the lowest.
	vs := slices.Clone(p.Voters)
	slices.Sort(vs)
	return vs[0]
}

// startRun sends StartRun to one node, calling straight into the service when
// that node is this one.
func startRun(ctx context.Context, cn *cluster.Node, local *PieService,
	node uint64, req *rpc.StartRunRequest) error {
	if node == cn.ID() {
		_, err := local.StartRun(ctx, req)
		return err
	}
	p, err := cn.Peers().Peer(node)
	if err != nil {
		return err
	}
	dctx, cancel := context.WithTimeout(ctx, rpc.MaxDeadline)
	defer cancel()
	_, err = p.Pie().StartRun(dctx, req)
	return err
}

// endRun is best-effort and never reported: it runs on the failure path too,
// where the caller already has a better error, and "the run failed AND could
// not be torn down" would replace a real cause with a cleanup detail. A node
// that misses its EndRun is reaped.
func endRun(cn *cluster.Node, local *PieService, node uint64, runID string) {
	// A fresh context, not the caller's: the caller's is very often already
	// cancelled by the time teardown runs, and teardown that skips itself
	// whenever the run failed is teardown that never runs when it matters.
	ctx, cancel := context.WithTimeout(context.Background(), rpc.MaxDeadline)
	defer cancel()
	if node == cn.ID() {
		_, _ = local.EndRun(ctx, &rpc.EndRunRequest{RunId: runID})
		return
	}
	p, err := cn.Peers().Peer(node)
	if err != nil {
		return
	}
	_, _ = p.Pie().EndRun(ctx, &rpc.EndRunRequest{RunId: runID})
}

// collectPartition brings one partition's answer home.
func collectPartition(ctx context.Context, cn *cluster.Node, local *PieService,
	node uint64, runID string, pid pie.PartitionID, topK *CollectTopK) ([]uint64, [][]byte, int, uint64, error) {

	if node == cn.ID() {
		if err := local.runs.Wait(ctx, runID); err != nil {
			return nil, nil, 0, 0, err
		}
		var verts []uint64
		var vals [][]byte
		var err error
		if topK != nil && topK.K > 0 {
			verts, vals, err = local.runs.TopKValues(runID, pid, int(topK.K), topK.Desc)
		} else {
			verts, vals, err = local.runs.Values(runID, pid)
		}
		if err != nil {
			return nil, nil, 0, 0, err
		}
		msgs, _ := local.runs.Messages(runID)
		steps, _ := local.runs.Supersteps(runID)
		return verts, vals, msgs, steps, nil
	}

	p, err := cn.Peers().Peer(node)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	dctx, cancel := context.WithTimeout(ctx, rpc.MaxDeadline)
	defer cancel()
	creq := &rpc.CollectRequest{RunId: runID, Partition: uint32(pid)}
	if topK != nil && topK.K > 0 {
		creq.TopK = topK.K
		creq.TopKDesc = topK.Desc
	}
	stream, err := p.Pie().Collect(dctx, creq)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	var verts []uint64
	var vals [][]byte
	var msgs int
	var steps uint64
	for {
		chunk, err := stream.Recv()
		if err != nil {
			if isStreamEnd(err) {
				break
			}
			return nil, nil, 0, 0, err
		}
		verts = append(verts, chunk.GetVertices()...)
		for _, v := range chunk.GetValues() {
			// Cloned: the bytes belong to this chunk's decode and are reused
			// once Recv is called again.
			vals = append(vals, append([]byte(nil), v...))
		}
		// Every chunk carries the same totals; the last one wins, which is
		// the same value as the first.
		msgs = int(chunk.GetMessages())
		steps = chunk.GetSupersteps()
	}
	return verts, vals, msgs, steps, nil
}

func toUint32s(pids []pie.PartitionID) []uint32 {
	out := make([]uint32, len(pids))
	for i, p := range pids {
		out[i] = uint32(p)
	}
	return out
}

// isStreamEnd reports whether a stream ended normally. io.EOF is how gRPC
// signals a clean end of a server stream, and it is NOT an error to report.
func isStreamEnd(err error) bool { return errors.Is(err, io.EOF) }
