package analytics

import "math"

// WalkBudget is W, the number of random walks per unit of residue
// (arXiv:1908.10583, Algorithm 2 lines 4 and 7 with r_sum cancelled):
//
//	omega   = r_sum * (2eps/3 + 2) * log(2/pf) / (eps^2 * delta)
//	omega_i = ceil( r(s,v_i) * omega / r_sum )  =  ceil( r(s,v_i) * W )
//
// There is NO vertex-count factor. An earlier version of fora.go multiplied
// by n, which at the conventional delta = 1/n drew n times more walks than
// the guarantee requires -- invisible in the n=60 and n=2000 tests, because
// over-sampling never fails an accuracy band, and ruinous at scale.
func WalkBudget(cfg SSPPRConfig) float64 {
	return (2*cfg.Epsilon/3 + 2) * math.Log(2/cfg.Pf) /
		(cfg.Epsilon * cfg.Epsilon * cfg.Delta)
}

// RMaxClosed is the paper's Equation 10 (section 3.2): the r_max that
// minimises O(1/r_max + m*r_max*W) by Lagrange multipliers,
//
//	r_max = (eps/sqrt(m)) * sqrt(delta / ((2eps/3+2)*log(2/pf))) = 1/sqrt(m*W)
//
// m is the EDGE count, and alpha does not appear -- the push term the
// balance uses is O(1/r_max), with no alpha in it. fora.go previously
// substituted the vertex count for m and multiplied by alpha, making its
// threshold wrong by sqrt(alpha*m/n): about 4.5x too high at average degree
// 100 and 0.63x at average degree 2.
//
// r_max is a pure cost knob: the epsilon/p_f guarantee holds for any value,
// because omega_i is computed from whatever residue actually remains. So a
// degenerate m degrades cost, never correctness -- m == 0 falls back to 1
// rather than returning +Inf, which would mark every vertex inactive and
// skip the push phase entirely.
func RMaxClosed(m uint64, cfg SSPPRConfig) float64 {
	if m == 0 {
		m = 1
	}
	return 1 / math.Sqrt(float64(m)*WalkBudget(cfg))
}
