package exec

import (
	"context"
	"fmt"
)

// ProcedureRunner runs a Cypher procedure and returns its rows.
//
// Declared here, in exec, and not in plan: internal/plan imports this package
// (its Compile builds an Operator), so exec must never import plan. The
// implementation lives in internal/server, which imports both. That is the
// whole reason the request type below is exec's rather than plan's.
type ProcedureRunner interface {
	RunProcedure(ctx context.Context, req ProcedureRequest) (ProcedureRows, error)
}

// ProcedureRequest is one call, with its arguments already evaluated.
//
// Evaluated at compile time rather than per row, because procedure arguments
// may not reference bound variables — so there is nothing a row could change
// about them, and evaluating once is not an optimisation but the semantics.
type ProcedureRequest struct {
	Name string
	// Args are in signature order: the positional arguments, then the
	// options map as a map[string]any.
	//
	// []any, not []Value: the options map has no Value kind, and forcing one
	// would mean inventing a map kind for the single place a procedure needs
	// it. Rows come BACK as Values, because those flow into the query.
	Args []any
	// Yields are the PROCEDURE's column names, in YIELD order. Aliasing is
	// the operator's business; a runner returns rows positionally against
	// this list and never learns what the caller renamed them to.
	Yields []string
	// TopK, when set, asks for only the best K rows. nil means all of them.
	TopK *ProcedureTopK
}

// ProcedureTopK is an ORDER BY ... LIMIT pushed into the run.
type ProcedureTopK struct {
	Column string
	Desc   bool
	K      int64
}

// ProcedureRows is one call's result.
//
// A cursor rather than a slice, so that a streaming Collect is a change
// BEHIND this interface rather than through it. Today's implementation
// materialises; nothing above here depends on that.
type ProcedureRows interface {
	// Next advances to the next row; false when exhausted OR failed.
	Next() bool
	// Row returns the current row's values, parallel to
	// ProcedureRequest.Yields.
	Row() []Value
	// Err reports the first failure, sticky. A consumer that materialises
	// MUST check it: an exhausted and a failed cursor are indistinguishable
	// from Next alone.
	Err() error
	// Close releases the result. Idempotent.
	Close()
}

// Procedure emits a procedure's rows, keyed by the caller's aliases.
//
// It has no child. A procedure call is a leaf: its rows do not depend on any
// input, which is what lets a CALL after a MATCH be an ordinary product
// rather than a per-row invocation.
type Procedure struct {
	runner  ProcedureRunner
	req     ProcedureRequest
	aliases []string

	started bool
	rows    ProcedureRows
	row     Row
	err     error
	closed  bool
}

var _ Operator = (*Procedure)(nil)

// NewProcedure builds the operator. aliases are the output names, parallel to
// req.Yields.
func NewProcedure(runner ProcedureRunner, req ProcedureRequest, aliases []string) *Procedure {
	return &Procedure{runner: runner, req: req, aliases: aliases}
}

// Next runs the procedure on its FIRST call, not at construction.
//
// Lazily, because a plan that is compiled and never executed must not launch
// a cluster-wide job — EXPLAIN compiles a plan and runs nothing, and a
// procedure that ran at Compile time would turn every EXPLAIN into a full
// PageRank.
func (p *Procedure) Next() bool {
	if p.err != nil {
		return false
	}
	if !p.started {
		p.started = true
		if p.runner == nil {
			// nil means this server has no procedure support wired. Naming
			// the procedure matters: the caller wrote a query, not a
			// configuration, and "runner is nil" tells them nothing.
			p.err = fmt.Errorf("exec: procedure %s is not available on this server", p.req.Name)
			return false
		}
		if len(p.aliases) != len(p.req.Yields) {
			p.err = fmt.Errorf("exec: procedure %s: %d aliases for %d yielded columns",
				p.req.Name, len(p.aliases), len(p.req.Yields))
			return false
		}
		rows, err := p.runner.RunProcedure(context.Background(), p.req)
		if err != nil {
			p.err = err
			return false
		}
		p.rows = rows
	}
	if !p.rows.Next() {
		// Distinguish exhausted from failed: the cursor contract says Next
		// alone cannot.
		p.err = p.rows.Err()
		return false
	}
	vals := p.rows.Row()
	if len(vals) != len(p.aliases) {
		p.err = fmt.Errorf("exec: procedure %s returned %d values for %d columns",
			p.req.Name, len(vals), len(p.aliases))
		return false
	}
	// A fresh Row per call: a consumer that retains one must not have it
	// rewritten underneath them by the next Next.
	row := make(Row, len(p.aliases))
	for i, a := range p.aliases {
		row[a] = vals[i]
	}
	p.row = row
	return true
}

func (p *Procedure) Row() Row { return p.row }

func (p *Procedure) Err() error {
	if p.err != nil {
		return p.err
	}
	if p.rows != nil {
		return p.rows.Err()
	}
	return nil
}

func (p *Procedure) Close() {
	if p.closed {
		return
	}
	p.closed = true
	if p.rows != nil {
		p.rows.Close()
	}
}
