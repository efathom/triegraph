package algo

import (
	"context"
	"math"

	"triegraph/internal/pie"
)

// BFS computes unweighted hop distances from Source by breadth-first
// traversal of OUT-edges only.
//
// This is the BFS half of spec §9.2's "SSSP / BFS" pairing, not weighted
// SSSP: GraphView yields neighbour ids with no edge weights, so there is no
// weight to relax against and a weighted shortest-path algorithm is not
// expressible here. It is named BFS, not SSSP, precisely so nobody later
// assumes weights that were never there.
//
// Traversal is DIRECTED, the opposite choice from WCC: BFS answers "what is
// reachable by following edges forward", so it consults only OutNeighbors.
// Consulting InNeighbors as well would silently turn it into undirected
// reachability, a different (and here, wrong) answer.
//
// S is uint64: a distance. Per pie.Algorithm's warning, a distance of 0 at
// the source is legitimate data, not "absent" — see the ok-form comments on
// every comparison below. Unreachable vertices are simply absent from Value;
// there is no sentinel distance for "no path".
//
// Unknown-source semantic (pinned, not an error): the Algorithm interface
// has no error channel, so when no fragment owns Source there is nothing to
// seed and nowhere to report it. PEval seeds nothing, no boundary message
// ever fires, and the run converges immediately to an EMPTY Values map.
// Callers must read empty Values as "source not held by any fragment in the
// run", not as "source isolated": an isolated-but-owned source still yields
// a one-entry map {source: 0}.
type BFS struct {
	Source uint64
}

func (b BFS) PEval(ctx context.Context, frag pie.FragmentView) (pie.State[uint64], struct{}) {
	st := pie.State[uint64]{Value: map[uint64]uint64{}}
	// Only the fragment that owns Source seeds it. Every other fragment
	// starts with an empty Value map and waits for a boundary message to
	// reach it — seeding Source everywhere would fabricate a distance-0
	// vertex on partitions that don't actually hold it.
	seed := map[uint64]uint64{}
	if frag.Owns(b.Source) {
		st.Value[b.Source] = 0
		seed[b.Source] = 0
	}
	st.Out = relax(frag, st.Value, seed)
	return st, struct{}{}
}

func (b BFS) IncEval(ctx context.Context, frag pie.FragmentView, st pie.State[uint64],
	msgs []pie.Msg[uint64], _ struct{}) (pie.State[uint64], struct{}, bool) {

	improved := map[uint64]uint64{}
	for _, m := range msgs {
		if !frag.Owns(m.Vertex) {
			continue
		}
		// Explicit presence check, per pie.Algorithm's warning: the source's
		// distance is genuinely 0, and a fresh map also reads 0 for a vertex
		// that has no entry yet. Reading st.Value[m.Vertex] bare (MaxID's
		// pattern, safe there only because 0 is a monotone max's true floor)
		// would make an unvisited vertex indistinguishable from one already
		// settled at distance 0, so a message offering 0 could be silently
		// dropped as "not an improvement".
		cur, seen := st.Value[m.Vertex]
		if !seen || m.Value < cur {
			st.Value[m.Vertex] = m.Value
			improved[m.Vertex] = m.Value
		}
	}
	if len(improved) == 0 {
		// Clear Out: same stale-Out hazard as WCC/MaxID — the returned
		// State is the same value that entered, so a prior Out would be
		// resent and double-counted if left in place.
		st.Out = nil
		return st, struct{}{}, true
	}
	st.Out = relax(frag, st.Value, improved)
	return st, struct{}{}, false
}

// Combine returns struct{}{}: BFS has no global state, only the per-vertex
// relaxation IncEval already handles.
func (BFS) Combine([]struct{}) struct{} { return struct{}{} }

func (BFS) Assemble(partials []pie.State[uint64]) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, p := range partials {
		for v, d := range p.Value {
			// Explicit presence check: a distance of 0 is a legitimate
			// value (the source's own distance), so "haven't seen this
			// vertex from any partial yet" must not be conflated with it.
			if cur, seen := out[v]; !seen || d < cur {
				out[v] = d
			}
		}
	}
	return out
}

// relax spreads each changed vertex's distance one hop further along
// OUT-edges only (directed traversal — see the BFS doc comment), following
// spec §8.6 boundary-only messaging: a locally-owned neighbour is relaxed in
// place, a foreign one gets a boundary message instead.
//
// It iterates LOCAL relaxation to a complete fixpoint before returning,
// mirroring MaxID.spread and wcc.propagate, rather than doing a single pass
// per call. A single pass would only carry a distance one hop per
// PEval/IncEval invocation; a chain of vertices three or more long that lives
// entirely inside one partition never crosses a partition boundary, so no
// message would ever arrive to trigger a second pass, and IncEval would
// report "converged" with the far end of the chain stuck one hop short of its
// true distance. This defect was found (and is being deliberately avoided
// here) in MaxID.spread and in wcc.propagate on the two prior tasks in this
// milestone.
//
// Boundary messages are still emitted only once per (destination, vertex),
// after that local fixpoint — not once per intermediate pass, which would
// inflate Result.Messages non-deterministically depending on map iteration
// order.
func relax(frag pie.FragmentView, dist, changed map[uint64]uint64) []pie.Msg[uint64] {
	boundary := map[[2]uint64]uint64{}
	g := frag.Graph()

	for len(changed) > 0 {
		next := map[uint64]uint64{}
		for v, d := range changed {
			// Saturate instead of wrapping: d+1 on math.MaxUint64 wraps
			// to 0, which reads as "this vertex IS the source" and then
			// propagates outward as a bogus second wave. Capping keeps
			// far vertices at MaxUint64, which compares as largest and
			// never improves anything it should not.
			nd := d + 1
			if nd < d || d == math.MaxUint64 {
				nd = math.MaxUint64
			}
			g.OutNeighbors(v, func(w uint64) bool {
				if frag.Owns(w) {
					// Presence check, not a zero-value read: an unvisited
					// local vertex must be distinguishable from one already
					// at distance 0.
					cur, seen := dist[w]
					if !seen || nd < cur {
						dist[w] = nd
						next[w] = nd
					}
					return true
				}
				p, ok := frag.OwnerOf(w)
				if !ok {
					return true
				}
				key := [2]uint64{uint64(p), w}
				if cur, seen := boundary[key]; !seen || nd < cur {
					boundary[key] = nd
				}
				return true
			})
		}
		changed = next
	}

	out := make([]pie.Msg[uint64], 0, len(boundary))
	for key, d := range boundary {
		out = append(out, pie.Msg[uint64]{
			Dst: pie.PartitionID(key[0]), Vertex: key[1], Value: d,
		})
	}
	return out
}
