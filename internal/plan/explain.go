package plan

import (
	"fmt"
	"strings"
)

// Explain renders the plan as an indented tree with cardinality estimates,
// the EXPLAIN output of spec §13.2.
func Explain(n Node) string {
	var b strings.Builder
	explain(&b, n, 0)
	return b.String()
}

func explain(b *strings.Builder, n Node, depth int) {
	if n == nil {
		return
	}
	b.WriteString(strings.Repeat("  ", depth))
	b.WriteString(n.String())
	if e := estOf(n); e > 0 {
		fmt.Fprintf(b, "  rows=%.0f", e)
	}
	b.WriteByte('\n')
	for _, c := range n.children() {
		explain(b, c, depth+1)
	}
}

// estOf reports the cardinality the cost model recorded on a node.
func estOf(n Node) float64 {
	switch t := n.(type) {
	case *Scan:
		return t.Est
	case *ExpandOp:
		return t.Est
	case *Intersect:
		return t.Est
	case *ProcedureCall:
		return t.Est
	}
	return 0
}
