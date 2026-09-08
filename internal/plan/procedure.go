package plan

import (
	"fmt"
	"strings"

	"triegraph/internal/exec"

	"triegraph/internal/cypher"
	"triegraph/internal/procs"
)

// call plans a CALL clause.
//
// The result is the ProcedureCall itself when the call opens the query, and
// a ProductOp over the input otherwise. A product, not an apply: arguments
// cannot reference bound variables, so the procedure's rows do not depend on
// the input's and the two are simply crossed.
func (b *builder) call(in Node, c *cypher.Call) (Node, error) {
	sig, ok := procs.Lookup(c.Name)
	if !ok {
		// List what this build has. The likely cause is a typo or a client
		// written against a newer catalogue, and neither is diagnosable from
		// "not found".
		return nil, fmt.Errorf("plan: no procedure %q; this build has %s",
			c.Name, strings.Join(procs.Names(), ", "))
	}
	if err := b.checkCallArgs(sig, c); err != nil {
		return nil, err
	}
	if err := checkYields(sig, c); err != nil {
		return nil, err
	}

	node := &ProcedureCall{Sig: sig, Args: c.Args, Yields: c.Yields}
	for _, y := range c.Yields {
		b.bound[y.Alias] = true
	}
	if in == nil {
		return node, nil
	}
	return &ProductOp{Left: in, Right: node}, nil
}

// checkCallArgs validates arity, the options map's keys, and — the rule that
// shapes the whole design — that no argument reads a bound variable.
func (b *builder) checkCallArgs(sig procs.Signature, c *cypher.Call) error {
	// Positional arguments, then the options map, which is required even when
	// empty so that a procedure gaining an option later does not change its
	// arity.
	want := len(sig.Positional) + 1
	if len(c.Args) != want {
		return fmt.Errorf("plan: procedure %s takes %d argument(s) — %s — and got %d",
			sig.Name, want, argShape(sig), len(c.Args))
	}

	for i, a := range c.Args {
		if v := firstVariable(a); v != "" {
			return fmt.Errorf("plan: procedure %s: argument %d references the bound variable %q; "+
				"procedure arguments must be literals or parameters, because %s runs over the whole "+
				"graph and a per-row call would be one cluster-wide run per row",
				sig.Name, i+1, v, sig.Name)
		}
	}

	// The options map is the last argument. A map literal is the only form
	// whose keys can be checked here; a parameter is opaque until execution
	// and is checked there.
	if m, ok := c.Args[len(c.Args)-1].(*cypher.MapLit); ok {
		known := map[string]bool{}
		for _, o := range sig.Options {
			known[o.Name] = true
		}
		for _, e := range m.Pairs {
			if !known[e.Key] {
				return fmt.Errorf("plan: procedure %s has no option %q; it accepts %s",
					sig.Name, e.Key, optionNames(sig))
			}
		}
	}
	return nil
}

// checkYields validates that every yielded column exists and that no alias
// repeats.
func checkYields(sig procs.Signature, c *cypher.Call) error {
	known := map[string]bool{}
	for _, y := range sig.Yields {
		known[y.Name] = true
	}
	seen := map[string]bool{}
	for _, y := range c.Yields {
		if !known[y.Name] {
			return fmt.Errorf("plan: procedure %s does not yield %q; it yields %s",
				sig.Name, y.Name, yieldNames(sig))
		}
		if seen[y.Alias] {
			// Two columns under one name would silently drop one: a Row is a
			// map keyed by alias.
			return fmt.Errorf("plan: procedure %s: %q is yielded twice", sig.Name, y.Alias)
		}
		seen[y.Alias] = true
	}
	return nil
}

// firstVariable returns the name of the first bound-variable reference in e,
// or "" when there is none.
//
// It walks the expression rather than checking its top level: `id(p)` is a
// FuncCall whose argument is the variable, and that is the exact shape the
// rule exists to catch.
func firstVariable(e cypher.Expr) string {
	switch t := e.(type) {
	case nil:
		return ""
	case *cypher.Variable:
		return t.Name
	case *cypher.Property:
		return firstVariable(t.Base)
	case *cypher.FuncCall:
		for _, a := range t.Args {
			if v := firstVariable(a); v != "" {
				return v
			}
		}
	case *cypher.Binary:
		if v := firstVariable(t.L); v != "" {
			return v
		}
		return firstVariable(t.R)
	case *cypher.Comparison:
		if v := firstVariable(t.L); v != "" {
			return v
		}
		return firstVariable(t.R)
	case *cypher.Unary:
		return firstVariable(t.X)
	case *cypher.ListLit:
		for _, x := range t.Items {
			if v := firstVariable(x); v != "" {
				return v
			}
		}
	case *cypher.MapLit:
		for _, en := range t.Pairs {
			if v := firstVariable(en.Val); v != "" {
				return v
			}
		}
	}
	return ""
}

func argShape(sig procs.Signature) string {
	parts := make([]string, 0, len(sig.Positional)+1)
	for _, p := range sig.Positional {
		parts = append(parts, p.Name)
	}
	return strings.Join(append(parts, "options map"), ", ")
}

func optionNames(sig procs.Signature) string {
	names := make([]string, len(sig.Options))
	for i, o := range sig.Options {
		names[i] = o.Name
	}
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

func yieldNames(sig procs.Signature) string {
	names := make([]string, len(sig.Yields))
	for i, y := range sig.Yields {
		names[i] = y.Name
	}
	return strings.Join(names, ", ")
}

// procedureRequest evaluates a call's arguments once, at compile time.
//
// Once, not per row, and that is the semantics rather than an optimisation:
// arguments may not reference bound variables, so there is nothing a row
// could change about them.
func procedureRequest(t *ProcedureCall, env Env) (exec.ProcedureRequest, error) {
	req := exec.ProcedureRequest{Name: t.Sig.Name}
	for _, y := range t.Yields {
		req.Yields = append(req.Yields, y.Name)
	}
	for i, a := range t.Args {
		v, err := constArg(a, env)
		if err != nil {
			return exec.ProcedureRequest{}, fmt.Errorf(
				"plan: procedure %s: argument %d: %w", t.Sig.Name, i+1, err)
		}
		req.Args = append(req.Args, v)
	}
	if t.TopK != nil {
		req.TopK = &exec.ProcedureTopK{Column: t.TopK.Column, Desc: t.TopK.Desc, K: t.TopK.K}
	}
	return req, nil
}

// constArg evaluates one argument: a literal, a map of literals, or a
// parameter looked up in env.Params.
//
// A missing parameter is an ERROR, not nil. A procedure handed a nil source
// vertex runs BFS from vertex 0, which seeds nothing and returns an empty
// result that reads as "the source is isolated" rather than "you forgot to
// bind $src".
func constArg(e cypher.Expr, env Env) (any, error) {
	switch t := e.(type) {
	case *cypher.Literal:
		// Through Param, NOT through Value, when Normalize lifted it.
		// cypher.Literal's own doc comment states the rule and the reason:
		// a planner that caches plans across queries differing only in
		// their literals must read the value through Param, or the first
		// caller's literals are baked into the cached plan and every later
		// caller gets their answers. A damping read from Value here is
		// exactly that bug.
		if t.Param != "" {
			v, ok := env.Params[t.Param]
			if !ok {
				return nil, fmt.Errorf("lifted literal $%s is not bound", t.Param)
			}
			return v, nil
		}
		return t.Value, nil
	case *cypher.Parameter:
		v, ok := env.Params[t.Name]
		if !ok {
			return nil, fmt.Errorf("parameter $%s is not bound", t.Name)
		}
		return v, nil
	case *cypher.MapLit:
		out := make(map[string]any, len(t.Pairs))
		for _, kv := range t.Pairs {
			v, err := constArg(kv.Val, env)
			if err != nil {
				return nil, fmt.Errorf("option %q: %w", kv.Key, err)
			}
			out[kv.Key] = v
		}
		return out, nil
	}
	return nil, fmt.Errorf("%T is not a literal or a parameter", e)
}
