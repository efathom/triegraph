package algo

import (
	"context"

	"triegraph/internal/pie"
)

// Defaults for PageRank's two knobs. Damping is the standard 0.85; Tolerance
// is the per-vertex rank change below which a fragment calls itself settled.
//
// There is deliberately NO iteration cap here. pie.Options.MaxSupersteps is
// the runtime's runaway guard and fails loudly with pie.ErrNoFixpoint. A
// second cap inside the algorithm would silently return an under-converged
// vector instead — and Tolerance is an accuracy decision that belongs to the
// algorithm, while the cap is a safety decision that belongs to the runtime.
//
// That runtime cap is not free of Damping, though: residue crossing a
// partition boundary decays by a factor of d every round trip, so the
// number of outer supersteps needed to fall below Tolerance scales roughly
// as log(base/tol)/log(1/d) — it grows with d, not just with the graph.
// Measured on the five-vertex fixture in pagerank_test.go split across two
// partitions (a cycle straddling the boundary), at Tolerance 1e-6: d=0.85
// converges in 54 supersteps, d=0.90 in 78, d=0.95 in 147. So
// PageRank{Damping: 0.95} run with a zero-valued pie.Options (MaxSupersteps
// defaults to 100) fails with pie.ErrNoFixpoint on that same graph — the cap
// has to be raised along with Damping, not left at the default.
const (
	defaultDamping   = 0.85
	defaultTolerance = 1e-6
)

// PRAgg is PageRank's per-superstep global aggregate.
//
// Vertices is the total vertex count. No fragment can know it — a fragment
// sees only the partition it owns — and PageRank's (1-d)/N base needs it, so
// it is folded across fragments at the runtime's existing barrier. This is the
// reason pie.Algorithm carries the A type parameter at all.
//
// MaxDelta is the largest per-vertex rank change observed this superstep, the
// quantity convergence is tested against.
type PRAgg struct {
	Vertices uint64
	MaxDelta float64
}

// PageRank computes global PageRank by accumulative residue push.
//
// # Formulation
//
// Push, not pull: a vertex distributes its own share along its OUT-edges, so
// only OutDegree and OutNeighbors are needed. The pull form would need
// InNeighbors, and push is what matches spec §9.2's boundary-residue exchange.
//
// The push is accumulative rather than synchronous Jacobi. State[float64]
// carries exactly one map per fragment and that map holds the ranks, so there
// is nowhere to persist either a previous-iteration rank vector or an
// unprocessed residue between supersteps. The accumulative form needs neither:
// a residue is either absorbed locally within this call or shipped once as a
// boundary message, and a delivered residue is applied and forgotten. It
// converges to exactly the same fixpoint, because
//
//	rank(v) = sum over k of (1-d)/N * (d P)^k
//
// is the Neumann series of r = (1-d)/N + d P^T r, and the push accumulates
// those terms in whatever order the residues happen to be processed. Order
// independence is what makes "run local to a fixpoint, then exchange
// boundaries" legitimate here.
//
// # Dangling vertices
//
// Self-loop convention, matching internal/analytics/fora.go: a vertex with no
// out-edges keeps its own damped mass instead of pushing it anywhere. This is
// what makes the ranks sum to 1 without a per-superstep global mass
// redistribution — which the PIE model has no place to put, since there is no
// coordinator-side hook between IncEval calls. Dropping the mass instead
// (the natural "outdeg == 0, nothing to do" reading) makes the vector sum to
// far less than 1 and changes every rank downstream.
//
// # Zero values
//
// Per pie.Algorithm's warning: a rank of 0 is what every vertex starts at and
// a residue of 0 is entirely ordinary, so "is this vertex initialised yet" is
// answered by a nil State.Value map, never by a rank comparing equal to zero.
// The one place a missing entry IS read as zero is `m[k] += x`, where 0 is
// addition's identity and the read is exactly right; each is flagged below.
type PageRank struct {
	// Damping is d, the probability of following an edge rather than
	// restarting. Zero (and anything outside (0,1)) means defaultDamping:
	// d = 0 is degenerate — every rank is exactly 1/N — so treating it as
	// "unset" costs nothing real.
	Damping float64
	// Tolerance is the per-vertex rank change below which a fragment reports
	// converged, and equally the residue below which propagation stops.
	// Zero or negative means defaultTolerance.
	Tolerance float64
}

func (p PageRank) damping() float64 {
	if p.Damping <= 0 || p.Damping >= 1 {
		return defaultDamping
	}
	return p.Damping
}

func (p PageRank) tolerance() float64 {
	if p.Tolerance <= 0 {
		return defaultTolerance
	}
	return p.Tolerance
}

// PEval counts this fragment's vertices and does nothing else.
//
// It cannot do anything else: every rank starts at the (1-d)/N base and N is
// the GLOBAL count, which is precisely what PEval's returned aggregate exists
// to help compute. Seeding from the fragment's own count would give each
// partition a different base and a rank vector that neither matches the true
// answer nor sums to 1.
//
// State.Value is left nil on purpose. It is the "IncEval has not initialised
// this fragment yet" marker, and it has to be the map's nilness rather than
// its contents: a fragment that owns no vertices is initialised and empty,
// which len(Value) == 0 cannot distinguish from uninitialised.
func (p PageRank) PEval(ctx context.Context, frag pie.FragmentView) (pie.State[float64], PRAgg) {
	var n uint64
	frag.Vertices(func(uint64) bool {
		n++
		return true
	})
	return pie.State[float64]{}, PRAgg{Vertices: n}
}

// IncEval seeds on its first call (when the folded global count is finally
// known), then absorbs incoming residue, runs local push to a fixpoint, and
// emits the residue that belongs to other partitions.
func (p PageRank) IncEval(ctx context.Context, frag pie.FragmentView, st pie.State[float64],
	msgs []pie.Msg[float64], global PRAgg) (pie.State[float64], PRAgg, bool) {

	residue := map[uint64]float64{}

	// Presence check on the map itself, not on any float in it: after
	// initialisation every owned vertex has an entry (rank 0 to begin with),
	// and rank 0 is legitimate data that must not read as "not seeded".
	if st.Value == nil {
		if global.Vertices == 0 {
			// Nothing anywhere to rank. Guarding this is not defensive
			// padding: (1-d)/0 is +Inf, which would then propagate as NaN
			// through every arithmetic operation below and produce a result
			// map full of NaN rather than an error.
			return pie.State[float64]{Value: map[uint64]float64{}}, PRAgg{}, true
		}
		base := (1 - p.damping()) / float64(global.Vertices)
		st.Value = map[uint64]float64{}
		frag.Vertices(func(v uint64) bool {
			st.Value[v] = 0
			residue[v] = base
			return true
		})
	}

	for _, m := range msgs {
		if !frag.Owns(m.Vertex) {
			continue
		}
		// `+=` on a possibly-missing key: safe, and the only correct thing.
		// Residues from several partitions must SUM, and 0 is addition's
		// identity, so the absent case genuinely is the zero case here.
		residue[m.Vertex] += m.Value
	}

	maxDelta, out := p.push(frag, st.Value, residue)
	st.Out = out
	// Vertices is re-reported every superstep because Runtime.Run re-folds
	// locals at every barrier: returning MaxDelta alone would collapse the
	// global count to 0 from superstep 1 onward. len(st.Value) is exact —
	// only owned vertices are ever written to it (seeded above, and every
	// other write is behind a frag.Owns check).
	agg := PRAgg{Vertices: uint64(len(st.Value)), MaxDelta: maxDelta}

	// Converged when nothing here moved by more than Tolerance. The runtime
	// ANDs this across fragments and additionally requires no messages in
	// flight, so a fragment settling early cannot end the run while a
	// neighbour is still pushing residue at it.
	return st, agg, maxDelta < p.tolerance()
}

// Combine sums Vertices and takes the max of MaxDelta.
//
// Both folds are ASSOCIATIVE, which pie.Algorithm requires: the runtime folds
// fragments in whatever order they appear, so a non-associative fold (an
// average, say) would make the answer depend on partition count — and every
// single-partition test would still pass.
//
// The zero value is the identity of both: 0 for a sum, and 0 for a max over
// MaxDelta because rank changes here are non-negative by construction (see
// push), so 0 is the true floor rather than a stand-in for "absent". That is
// the same argument that makes MaxID's bare map read safe, and it does NOT
// generalise — it is spelled out rather than assumed.
func (PageRank) Combine(locals []PRAgg) PRAgg {
	var out PRAgg
	for _, a := range locals {
		out.Vertices += a.Vertices
		if a.MaxDelta > out.MaxDelta {
			out.MaxDelta = a.MaxDelta
		}
	}
	return out
}

// Assemble concatenates the fragments' rank maps.
//
// Unlike WCC and BFS there is no min to take: partitions own disjoint vertex
// sets, so each vertex appears in exactly one partial and the value is copied
// verbatim. A rank of 0 is copied as 0 rather than skipped — dropping "empty
// looking" entries would silently shrink the result for an isolated vertex
// that legitimately settled at, or near, zero.
func (PageRank) Assemble(partials []pie.State[float64]) map[uint64]float64 {
	out := map[uint64]float64{}
	for _, part := range partials {
		for v, r := range part.Value {
			out[v] = r
		}
	}
	return out
}

// push drives local residue to a fixpoint and returns the largest total rank
// change it applied plus the boundary messages it accumulated.
//
// It iterates until no local residue is worth propagating, rather than doing a
// single pass per call. A single pass is the defect already written twice on
// this project (MaxID.spread, wcc.propagate), and it is worse here than there:
// residue has nowhere to live between supersteps — State[float64] holds ranks
// — so a residue left unpropagated at the end of a call is not merely delayed,
// it is destroyed. A chain inside one partition would keep only its first hop's
// contribution and no message would ever exist to drive a second superstep.
//
// Boundary residue is accumulated per (destination, vertex) across every pass
// and emitted ONCE at the end. Emitting per pass would send ~51 messages for
// a single boundary vertex at a 1e-12 tolerance and make Result.Messages
// depend on map iteration order.
//
// Residues are non-negative throughout: each starts at (1-d)/N > 0 or arrives
// from another fragment, and every push multiplies by d/outdeg > 0. So ranks
// only ever increase, and the rank change equals its own absolute value —
// which is why no math.Abs appears below.
func (p PageRank) push(frag pie.FragmentView, rank, residue map[uint64]float64) (float64, []pie.Msg[float64]) {
	d := p.damping()
	// tol doubles as the cutoff below which residue stops being propagated.
	// Some cutoff is mandatory, not an optimisation: with the self-loop
	// convention a dangling vertex pushes to itself forever, and any cycle
	// recirculates forever, each round only d times smaller. Cutting off a
	// LOCAL residue at Tolerance costs at most Tolerance*d/(1-d) of
	// unpropagated mass per vertex, which is the accuracy the caller asked
	// for by naming that tolerance. This bound covers only this local case —
	// see the boundary cutoff below (where val < tol is checked again) for
	// the other place residue is discarded, whose worst case is a different
	// shape entirely.
	tol := p.tolerance()
	g := frag.Graph()

	boundary := map[[2]uint64]float64{}
	applied := map[uint64]float64{}

	for len(residue) > 0 {
		next := map[uint64]float64{}
		for v, r := range residue {
			// Absorb first, propagate second. Residue below the cutoff is
			// still added to the rank — only its onward push is skipped —
			// which keeps the discarded mass down to d*r instead of r/(1-d).
			// Both `+=` reads treat a missing key as 0, correctly: these are
			// running sums.
			rank[v] += r
			applied[v] += r
			if r < tol {
				continue
			}

			mass := d * r
			deg := g.OutDegree(v)
			if deg == 0 {
				// Self-loop convention: a dangling vertex keeps its own
				// damped mass. Without this the vector stops summing to 1
				// and every rank reachable from a dangling vertex is wrong.
				next[v] += mass
				continue
			}
			// OutDegree counts foreign neighbours too, which is correct: the
			// split is over the real out-degree, and the foreign portion
			// leaves as a boundary message rather than vanishing.
			share := mass / float64(deg)
			g.OutNeighbors(v, func(w uint64) bool {
				if frag.Owns(w) {
					next[w] += share
					return true
				}
				pid, ok := frag.OwnerOf(w)
				if !ok {
					// Unresolvable owner. The fragment records this itself
					// (see pie.FragmentView.Err) and the runtime aborts the
					// run, so there is nothing to do here but not corrupt
					// the local answer.
					return true
				}
				boundary[[2]uint64{uint64(pid), w}] += share
				return true
			})
		}
		residue = next
	}

	var maxDelta float64
	for _, delta := range applied {
		if delta > maxDelta {
			maxDelta = delta
		}
	}

	out := make([]pie.Msg[float64], 0, len(boundary))
	for key, val := range boundary {
		// The same cutoff, and for a harder reason than accuracy: the runtime
		// only ends a run when no messages are in flight, so shipping
		// arbitrarily small residue across a cross-partition cycle would keep
		// producing messages forever and end in pie.ErrNoFixpoint.
		//
		// This is the SECOND place residue is discarded, and it is not the
		// same shape as the local cutoff above. There, a below-tolerance r is
		// still absorbed into rank[v] and only its onward push (d*r) is lost.
		// Here, val belongs to a vertex this fragment does not own, so
		// dropping the message loses val itself, in full — not d*val — since
		// there is nowhere local to absorb it. This case is undocumented by
		// the Tolerance*d/(1-d) bound above; empirically it stays small in
		// practice (the five-vertex fixture in pagerank_test.go loses a total
		// of ~2.5e-5 of rank mass at the default Tolerance of 1e-6, inside
		// the N*tol*d/(1-d) bound that bound implies for the whole graph),
		// but that is an observation about this fixture, not a proven bound
		// on this cutoff.
		if val < tol {
			continue
		}
		out = append(out, pie.Msg[float64]{
			Dst: pie.PartitionID(key[0]), Vertex: key[1], Value: val,
		})
	}
	return maxDelta, out
}
