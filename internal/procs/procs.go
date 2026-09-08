// Package procs is the catalog of Cypher procedures the `triegraph.*`
// namespace exposes: their names, arguments and yielded columns.
//
// Metadata only. It runs nothing and imports nothing, and that is the point
// — internal/plan must validate a CALL at plan time, and internal/plan cannot
// import internal/server (server imports plan). Putting the catalog here lets
// the planner answer "does this procedure exist, and does it yield that
// column" without either package learning about the other.
//
// A signature NAMES the PIE algorithm that computes it rather than binding
// one. Binding would drag in internal/pie's type parameters and every codec,
// which is exactly the coupling this package exists to avoid; internal/server
// maps an algorithm name to its Codec[S] instead.
package procs

import (
	"fmt"
	"slices"
)

// Kind is a procedure parameter's or yielded column's type.
//
// Deliberately tiny. Procedure arguments are scalars and every yielded column
// here is an integer or a float; a richer type system would be speculation
// about procedures that do not exist.
type Kind int

const (
	// KindInt is an integer-valued parameter or column: a vertex id, a
	// component id, a hop count, a superstep cap.
	KindInt Kind = iota + 1
	// KindFloat is a real-valued parameter or column: a rank, a damping
	// factor, a tolerance.
	KindFloat
)

func (k Kind) String() string {
	switch k {
	case KindInt:
		return "int"
	case KindFloat:
		return "float"
	}
	return "unknown"
}

// Param is one procedure argument.
type Param struct {
	Name string
	Kind Kind
	// Required marks a positional argument that has no default. An option in
	// the config map is never required: an absent option means the
	// algorithm's own documented default, which is why every procedure here
	// accepts an empty map.
	Required bool
}

// Column is one yielded column.
type Column struct {
	Name string
	Kind Kind
}

// Signature is everything about a procedure that the PLANNER needs and the
// executor does not.
type Signature struct {
	Name string
	// Positional are the arguments before the options map.
	Positional []Param
	// Options are the keys the config map accepts. The map itself is always
	// required, even when empty: a procedure that gained an option later
	// would otherwise change its arity and break every existing call.
	Options []Param
	// Yields are the columns, in YIELD order. Always (vid, value) — see
	// ValueColumn.
	Yields []Column
	// Algorithm and Version name the PIE registry entry that computes this.
	// A node that does not hold that pair refuses the run rather than
	// answering from a different implementation.
	Algorithm string
	Version   uint32
}

// ValueColumn is the yielded column that is not the vertex id — the one a
// top-k pushdown may rank by.
//
// Every procedure here yields exactly (vid, value), which is a property of
// the PIE algorithms behind them: each computes one number per vertex. A
// procedure that yielded something else would need a different pushdown rule,
// so this panics rather than guessing, and the panic is unreachable from any
// registered signature.
func (s Signature) ValueColumn() Column {
	if len(s.Yields) != 2 {
		panic(fmt.Sprintf("procs: %s yields %d columns; the (vid, value) shape is assumed by the top-k pushdown",
			s.Name, len(s.Yields)))
	}
	return s.Yields[1]
}

// maxSupersteps bounds a run and every procedure accepts it. Zero means the
// runtime's own default (pie.Options.MaxSupersteps), so an absent option is
// not a degenerate run.
var maxSupersteps = Param{Name: "maxSupersteps", Kind: KindInt}

var registry = map[string]Signature{
	"triegraph.pagerank.global": {
		Name: "triegraph.pagerank.global",
		Options: []Param{
			// Zero means unset for both, and PageRank applies its documented
			// defaults (d=0.85, tol=1e-6). See algo.PageRank's field docs for
			// why a zero damping is treated as unset rather than honoured.
			{Name: "damping", Kind: KindFloat},
			{Name: "tolerance", Kind: KindFloat},
			maxSupersteps,
		},
		Yields:    []Column{{Name: "vid", Kind: KindInt}, {Name: "score", Kind: KindFloat}},
		Algorithm: "triegraph.pagerank",
		Version:   1,
	},
	"triegraph.wcc": {
		Name:      "triegraph.wcc",
		Options:   []Param{maxSupersteps},
		Yields:    []Column{{Name: "vid", Kind: KindInt}, {Name: "component", Kind: KindInt}},
		Algorithm: "triegraph.wcc",
		Version:   1,
	},
	"triegraph.bfs": {
		Name: "triegraph.bfs",
		// The source is positional, matching spec §9.4's shape for a
		// source-bearing procedure, and required: BFS with no source seeds
		// nothing and converges immediately to an EMPTY result, which reads
		// as "the source is isolated" rather than as a missing argument.
		Positional: []Param{{Name: "source", Kind: KindInt, Required: true}},
		Options:    []Param{maxSupersteps},
		Yields:     []Column{{Name: "vid", Kind: KindInt}, {Name: "distance", Kind: KindInt}},
		Algorithm:  "triegraph.bfs",
		Version:    1,
	},
}

// Lookup returns a procedure's signature.
func Lookup(name string) (Signature, bool) {
	s, ok := registry[name]
	return s, ok
}

// All returns every signature, ascending by name.
//
// Sorted so an error that lists the available procedures reads identically
// every time; Go randomises map iteration, and a diagnostic that reshuffles
// itself is one nobody can diff.
func All() []Signature {
	out := make([]Signature, 0, len(registry))
	for _, s := range registry {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b Signature) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}
		return 0
	})
	return out
}

// Names returns every procedure name, ascending — what an "unknown procedure"
// error lists.
func Names() []string {
	all := All()
	out := make([]string, len(all))
	for i, s := range all {
		out[i] = s.Name
	}
	return out
}
