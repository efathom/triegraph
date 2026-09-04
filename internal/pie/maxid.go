package pie

import "context"

// MaxID propagates each vertex's maximum reachable id to a fixpoint.
//
// It exists to prove the runtime, not to be useful: every vertex in a
// connected component ends holding that component's largest id, which is a
// closed-form answer a test can assert without reimplementing the algorithm.
// Real algorithms are M3-3.
//
// MaxID is Algorithm[uint64, struct{}], not generic over S: it propagates
// vertex ids, and a float64 value type cannot exactly represent an id above
// 2^53 — ids in this system routinely exceed that. MaxID is precisely the
// algorithm a float64 value type would have silently corrupted. Its aggregate
// is struct{}: it has no global state, so Combine is a no-op.
type MaxID struct{}

func (MaxID) PEval(ctx context.Context, frag FragmentView) (State[uint64], struct{}) {
	st := State[uint64]{Value: map[uint64]uint64{}}
	frag.Vertices(func(v uint64) bool {
		st.Value[v] = v
		return true
	})
	st.Out = spread(frag, st.Value, st.Value)
	return st, struct{}{}
}

func (MaxID) IncEval(ctx context.Context, frag FragmentView, st State[uint64], msgs []Msg[uint64], global struct{}) (State[uint64], struct{}, bool) {
	raised := map[uint64]uint64{}
	for _, m := range msgs {
		// A correct Placement never routes a message here for a vertex this
		// fragment doesn't own, but st.Value[m.Vertex] defaults to 0 for an
		// unknown key, so a misrouted message would otherwise silently
		// create a Value entry for a foreign vertex that then reaches
		// Assemble. Guard against that rather than trust routing blindly.
		if !frag.Owns(m.Vertex) {
			continue
		}
		if m.Value > st.Value[m.Vertex] {
			st.Value[m.Vertex] = m.Value
			raised[m.Vertex] = m.Value
		}
	}
	if len(raised) == 0 {
		// Clear Out: the caller hands back the same State by value, so a
		// stale Out from an earlier superstep would otherwise be resent and
		// double-counted in Result.Messages. The runtime clears Out after
		// sending today, making this nil already, but that is a property of
		// one caller, not of this return value.
		st.Out = nil
		return st, struct{}{}, true // nothing changed: this fragment has converged
	}
	st.Out = spread(frag, st.Value, raised)
	return st, struct{}{}, false
}

// Combine returns struct{}{}: MaxID has no global state, only the per-vertex
// propagation IncEval already handles.
func (MaxID) Combine(locals []struct{}) struct{} { return struct{}{} }

func (MaxID) Assemble(partials []State[uint64]) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, p := range partials {
		for v, val := range p.Value {
			if val > out[v] {
				out[v] = val
			}
		}
	}
	return out
}

// spread pushes each changed vertex's value along its out-edges, keeping
// local propagation local and emitting a message only when the neighbour
// belongs to another partition — the boundary-only discipline of spec §8.6.
// For local vertices, it iterates to convergence before emitting.
// For boundary vertices, it accumulates the final converged value and emits
// exactly one message per (destination, vertex) pair after convergence.
func spread(frag FragmentView, value, changed map[uint64]uint64) []Msg[uint64] {
	// Accumulate final boundary values: key is (dst, vertex), value is the max.
	boundary := make(map[[2]uint64]uint64)
	g := frag.Graph()

	// Iterate to convergence for local vertices.
	for len(changed) > 0 {
		next := map[uint64]uint64{}
		for v, val := range changed {
			g.OutNeighbors(v, func(w uint64) bool {
				if frag.Owns(w) {
					if val > value[w] {
						value[w] = val
						next[w] = val
					}
					return true
				}
				if p, ok := frag.OwnerOf(w); ok {
					// Accumulate the max value for this boundary vertex.
					key := [2]uint64{uint64(p), w}
					if val > boundary[key] {
						boundary[key] = val
					}
				}
				return true
			})
		}
		changed = next
	}

	// Emit exactly one message per boundary (destination, vertex) pair.
	var out []Msg[uint64]
	for key, val := range boundary {
		out = append(out, Msg[uint64]{Dst: PartitionID(key[0]), Vertex: key[1], Value: val})
	}
	return out
}
