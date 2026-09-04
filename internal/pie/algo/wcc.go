// Package algo holds the built-in PIE algorithms (spec §9.2).
//
// They live here rather than in internal/analytics because internal/pie
// imports internal/analytics for GraphView, so analytics cannot import pie for
// Algorithm without a cycle. A subpackage can import its parent, so algo
// imports both.
package algo

import (
	"context"

	"triegraph/internal/pie"
)

// WCC labels weakly connected components by propagating the smallest vertex id
// in each component.
//
// Edges are treated as UNDIRECTED — that is what "weakly" means. An
// implementation that consulted only out-edges would compute forward
// reachability instead, which produces a plausible-looking labelling that is
// simply a different answer.
//
// S is uint64 and stays exact: labels ARE vertex ids, and this system's ids
// routinely exceed 2^53, where float64 would silently corrupt them.
type WCC struct{}

func (WCC) PEval(ctx context.Context, frag pie.FragmentView) (pie.State[uint64], struct{}) {
	st := pie.State[uint64]{Value: map[uint64]uint64{}}
	frag.Vertices(func(v uint64) bool {
		st.Value[v] = v
		return true
	})
	st.Out = propagate(frag, st.Value, st.Value)
	return st, struct{}{}
}

func (WCC) IncEval(ctx context.Context, frag pie.FragmentView, st pie.State[uint64],
	msgs []pie.Msg[uint64], _ struct{}) (pie.State[uint64], struct{}, bool) {

	lowered := map[uint64]uint64{}
	for _, m := range msgs {
		if !frag.Owns(m.Vertex) {
			continue
		}
		// Explicit presence check: a label of 0 is a legitimate vertex id, so
		// a missing entry must not be read as the zero value (unlike MaxID,
		// whose monotone *max* over unsigned ids makes 0 a safe "absent"
		// stand-in — WCC propagates a *minimum*, so 0 is an ordinary label).
		cur, seen := st.Value[m.Vertex]
		if !seen || m.Value < cur {
			st.Value[m.Vertex] = m.Value
			lowered[m.Vertex] = m.Value
		}
	}
	if len(lowered) == 0 {
		// Clear Out: IncEval returns the same State by value, so returning
		// st untouched would carry a stale Out from an earlier superstep
		// into the runtime's next Send (and its Messages count). The
		// runtime nils Out after sending today, so this is already nil via
		// that path — cleared here so the return value is correct on its
		// own, not only through one caller's discipline.
		st.Out = nil
		return st, struct{}{}, true
	}
	st.Out = propagate(frag, st.Value, lowered)
	return st, struct{}{}, false
}

// Combine returns struct{}{}: WCC has no global state, only the per-vertex
// propagation IncEval already handles.
func (WCC) Combine([]struct{}) struct{} { return struct{}{} }

func (WCC) Assemble(partials []pie.State[uint64]) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, p := range partials {
		for v, label := range p.Value {
			if cur, seen := out[v]; !seen || label < cur {
				out[v] = label
			}
		}
	}
	return out
}

// propagate spreads each changed label to every neighbour in BOTH directions
// (spec §8.6 boundary-only messaging; "weakly" connected means undirected).
//
// It iterates LOCAL propagation to a complete fixpoint before returning —
// mirroring MaxID's spread — rather than doing a single pass per call. A
// single pass would only carry a label one hop per PEval/IncEval invocation;
// a chain of vertices three or more long that lives entirely inside one
// partition never crosses a partition boundary, so no message would ever
// arrive to trigger a second pass, and IncEval would report "converged" with
// the far end of the chain stuck one hop short of the true component label.
// Boundary messages are still emitted only once per (destination, vertex),
// after that local fixpoint, never per intermediate pass.
func propagate(frag pie.FragmentView, value, changed map[uint64]uint64) []pie.Msg[uint64] {
	boundary := map[[2]uint64]uint64{}
	g := frag.Graph()

	for len(changed) > 0 {
		next := map[uint64]uint64{}
		visit := func(label uint64) func(uint64) bool {
			return func(w uint64) bool {
				if frag.Owns(w) {
					// Presence check: a label of 0 is ordinary here, not "unset".
					if cur, seen := value[w]; !seen || label < cur {
						value[w] = label
						next[w] = label
					}
					return true
				}
				p, ok := frag.OwnerOf(w)
				if !ok {
					return true
				}
				key := [2]uint64{uint64(p), w}
				if cur, seen := boundary[key]; !seen || label < cur {
					boundary[key] = label
				}
				return true
			}
		}
		for v, label := range changed {
			g.OutNeighbors(v, visit(label))
			g.InNeighbors(v, visit(label))
		}
		changed = next
	}

	out := make([]pie.Msg[uint64], 0, len(boundary))
	for key, label := range boundary {
		out = append(out, pie.Msg[uint64]{
			Dst: pie.PartitionID(key[0]), Vertex: key[1], Value: label,
		})
	}
	return out
}
