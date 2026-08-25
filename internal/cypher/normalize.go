package cypher

import (
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
)

// Normalize strips literals and rebinds parameters so that
//
//	MATCH (n:Person {name:'x'}) RETURN n
//
// and the same query with {name:'y'} share one plan-cache entry
// (spec §8.5, plan §4.6). The returned map rebinds $npN to the literal
// values in canonical order; the 64-bit key is the FNV-1a hash of the
// canonical form (structure + literal placeholders only).
//
// Normalize also stamps each *Literal with the parameter name it was lifted
// into, so a plan built from the statement afterwards reads the value from
// the parameter map instead of from the literal. Stripping the literal from
// the cache key without also lifting it out of the plan is what makes a
// plan cache return the wrong rows.
//
// The stamping is deterministic — the walk order fixes the names — so
// normalizing the same statement twice produces the same key, the same
// parameters and the same stamps.
func Normalize(s *Statement) (key uint64, params map[string]any) {
	key, _, params = NormalizeCanonical(s)
	return key, params
}

// NormalizeCanonical is Normalize plus the canonical form itself. A plan
// cache should key on the canonical string, not on the 64-bit hash: the
// hash is unkeyed FNV-1a, so a collision is constructible by anyone who can
// submit a query, and a collision means running someone else's plan.
func NormalizeCanonical(s *Statement) (key uint64, canon string, params map[string]any) {
	params = map[string]any{}
	var b strings.Builder
	b.WriteString("T1|")
	canonStmt(s, &b, params)
	canon = b.String()
	h := fnv.New64a()
	h.Write([]byte(canon))
	return h.Sum64(), canon, params
}

// tok writes a variable-length token with a recoverable boundary. The
// canonical form is a byte string that must distinguish any two structurally
// different queries; concatenating bare identifiers does not, because
// "a"+"bc" and "ab"+"c" are the same bytes. Every identifier, label, alias
// and property name goes through here.
func tok(b *strings.Builder, prefix, s string) {
	b.WriteString(prefix)
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteString(":")
	b.WriteString(s)
}

func canonStmt(s *Statement, b *strings.Builder, params map[string]any) {
	canonClauses(s.Clauses, b, params)
	for _, u := range s.Unions {
		if u.All {
			b.WriteString("|UA|")
		} else {
			b.WriteString("|UU|")
		}
		canonClauses(u.Clauses, b, params)
	}
}

func canonClauses(cs []Clause, b *strings.Builder, params map[string]any) {
	for _, c := range cs {
		canonClause(c, b, params)
		b.WriteString(";")
	}
}

func canonClause(c Clause, b *strings.Builder, params map[string]any) {
	switch t := c.(type) {
	case *Match:
		b.WriteString("MATCH")
		if t.Optional {
			b.WriteString("?")
		}
		b.WriteString("{")
		for _, p := range t.Patterns {
			canonPattern(&p, b, params)
		}
		b.WriteString("}")
		if t.Where != nil {
			b.WriteString("WH(")
			canonExpr(t.Where, b, params)
			b.WriteString(")")
		}
	case *Unwind:
		b.WriteString("UNWIND")
		canonExpr(t.Expr, b, params)
		tok(b, "AS", t.As)
	case *Create:
		b.WriteString("CREATE{")
		for _, p := range t.Patterns {
			canonPattern(&p, b, params)
		}
		b.WriteString("}")
	case *Merge:
		b.WriteString("MERGE(")
		canonPart(&t.Part, b, params)
		b.WriteString(")")
		canonSetItems("M", t.OnMatch, b, params)
		canonSetItems("C", t.OnCreate, b, params)
	case *Delete:
		b.WriteString("DELETE")
		if t.Detach {
			b.WriteString("D")
		}
		b.WriteString("{")
		for _, e := range t.Exprs {
			canonExpr(e, b, params)
		}
		b.WriteString("}")
	case *Set:
		b.WriteString("SET{")
		canonSetItems("", t.Items, b, params)
		b.WriteString("}")
	case *Remove:
		b.WriteString("REMOVE{")
		for _, it := range t.Items {
			switch it.Kind {
			case RemoveProp:
				b.WriteString("P")
				canonExpr(it.Prop.Base, b, params)
				tok(b, ".", it.Prop.Prop)
			default:
				tok(b, "L", it.Var)
				canonStrs(it.Labels, b)
			}
		}
		b.WriteString("}")
	case *Return:
		b.WriteString("RETURN")
		canonProjection(t, b, params)
	case *With:
		b.WriteString("WITH")
		canonProjection(&Return{Distinct: t.Distinct, Items: t.Items, OrderBy: t.OrderBy, Skip: t.Skip, Lim: t.Lim}, b, params)
		if t.Where != nil {
			b.WriteString("WH(")
			canonExpr(t.Where, b, params)
			b.WriteString(")")
		}
	default:
		// A node the encoder does not know contributes zero bytes, which
		// silently collides two different queries in the plan cache. Fail
		// loudly instead: a wrong plan is worse than a crash.
		panic(fmt.Sprintf("cypher: Normalize: unhandled Clause %T", c))
	}
}

func canonSetItems(prefix string, items []SetItem, b *strings.Builder, params map[string]any) {
	for _, it := range items {
		b.WriteString(prefix)
		switch it.Kind {
		case SetProp:
			b.WriteString("P")
			canonExpr(it.Prop.Base, b, params)
			tok(b, ".", it.Prop.Prop)
			b.WriteString("=")
			canonExpr(it.Value, b, params)
		case SetVar:
			tok(b, "V", it.Var)
			if it.Add {
				b.WriteString("+=")
			} else {
				b.WriteString("=")
			}
			canonExpr(it.Value, b, params)
		default:
			tok(b, "L", it.Var)
			canonStrs(it.Labels, b)
		}
	}
}

func canonProjection(r *Return, b *strings.Builder, params map[string]any) {
	if r.Distinct {
		b.WriteString("D")
	}
	b.WriteString("{")
	for _, it := range r.Items {
		canonExpr(it.Expr, b, params)
		tok(b, "AS", it.Alias)
		b.WriteString(",")
	}
	b.WriteString("}")
	if len(r.OrderBy) > 0 {
		b.WriteString("ORDER")
		for _, o := range r.OrderBy {
			canonExpr(o.Expr, b, params)
			if o.Desc {
				b.WriteString("D")
			} else {
				b.WriteString("A")
			}
			b.WriteString(",")
		}
	}
	if r.Skip != nil {
		b.WriteString("SKIP" + strconv.FormatInt(*r.Skip, 10))
	}
	if r.Lim != nil {
		b.WriteString("LIM" + strconv.FormatInt(*r.Lim, 10))
	}
}

func canonPattern(p *Pattern, b *strings.Builder, params map[string]any) {
	for i := range p.Parts {
		canonPart(&p.Parts[i], b, params)
		b.WriteString(",")
	}
}

func canonPart(pp *PatternPart, b *strings.Builder, params map[string]any) {
	if pp.Variable != "" {
		tok(b, "", pp.Variable)
		b.WriteString("=")
	}
	canonNode(&pp.Nodes[0], b, params)
	for i, r := range pp.Rels {
		canonRel(&r, b, params)
		canonNode(&pp.Nodes[i+1], b, params)
	}
}

func canonNode(n *NodePattern, b *strings.Builder, params map[string]any) {
	b.WriteString("(")
	tok(b, "", n.Variable)
	canonStrs(n.Labels, b)
	canonPropMap(n.Props, b, params)
	b.WriteString(")")
}

func canonRel(r *RelPattern, b *strings.Builder, params map[string]any) {
	// One distinct token per direction. Writing "-" for both DirOut and
	// DirBoth and then appending ">" to both makes the two serialise
	// identically, which hands a directed plan to an undirected query.
	switch r.Dir {
	case DirOut:
		b.WriteString("->")
	case DirIn:
		b.WriteString("<-")
	default:
		b.WriteString("--")
	}
	b.WriteString("[")
	tok(b, "", r.Variable)
	canonStrs(r.Types, b)
	if r.Range != nil {
		if r.Range.Min != nil {
			b.WriteString(strconv.FormatInt(*r.Range.Min, 10))
		}
		b.WriteString("..")
		if r.Range.Max != nil {
			b.WriteString(strconv.FormatInt(*r.Range.Max, 10))
		}
	}
	canonPropMap(r.Props, b, params)
	b.WriteString("]")
}

func canonPropMap(m map[string]Expr, b *strings.Builder, params map[string]any) {
	if len(m) == 0 {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b.WriteString("{")
	for _, k := range keys {
		tok(b, "", k)
		b.WriteString(":")
		canonExpr(m[k], b, params)
	}
	b.WriteString("}")
}

func canonStrs(xs []string, b *strings.Builder) {
	for _, x := range xs {
		tok(b, ":", x)
	}
}

func canonExpr(e Expr, b *strings.Builder, params map[string]any) {
	if e == nil {
		b.WriteString("?")
		return
	}
	switch t := e.(type) {
	case *Literal:
		canonLit(t, b, params)
	case *Parameter:
		b.WriteString("$P")
	case *Variable:
		tok(b, "V", t.Name)
	case *Property:
		canonExpr(t.Base, b, params)
		tok(b, ".", t.Prop)
	case *Unary:
		b.WriteString(t.Op + "(")
		canonExpr(t.X, b, params)
		b.WriteString(")")
	case *Binary:
		b.WriteString("(")
		canonExpr(t.L, b, params)
		b.WriteString(t.Op)
		canonExpr(t.R, b, params)
		b.WriteString(")")
	case *Comparison:
		b.WriteString("(")
		canonExpr(t.L, b, params)
		b.WriteString(t.Op)
		canonExpr(t.R, b, params)
		b.WriteString(")")
	case *StringExpr:
		b.WriteString("(")
		canonExpr(t.L, b, params)
		b.WriteString(t.Op)
		canonExpr(t.R, b, params)
		b.WriteString(")")
	case *In:
		canonExpr(t.X, b, params)
		b.WriteString("IN")
		canonExpr(t.List, b, params)
	case *IsNull:
		canonExpr(t.X, b, params)
		if t.Not {
			b.WriteString("!NULL")
		} else {
			b.WriteString("NULL")
		}
	case *LabelCheck:
		canonExpr(t.Base, b, params)
		canonStrs(t.Labels, b)
	case *ListLit:
		b.WriteString("[")
		for _, it := range t.Items {
			canonExpr(it, b, params)
		}
		b.WriteString("]")
	case *MapLit:
		b.WriteString("{")
		for _, p := range t.Pairs {
			tok(b, "", p.Key)
			b.WriteString(":")
			canonExpr(p.Val, b, params)
		}
		b.WriteString("}")
	case *Index:
		canonExpr(t.Base, b, params)
		b.WriteString("[")
		canonExpr(t.I, b, params)
		b.WriteString("]")
	case *Slice:
		canonExpr(t.Base, b, params)
		b.WriteString("[")
		if t.From != nil {
			canonExpr(t.From, b, params)
		}
		b.WriteString("..")
		if t.To != nil {
			canonExpr(t.To, b, params)
		}
		b.WriteString("]")
	case *FuncCall:
		tok(b, "", t.Name)
		b.WriteString("(")
		if t.Distinct {
			b.WriteString("D")
		}
		for _, a := range t.Args {
			canonExpr(a, b, params)
		}
		b.WriteString(")")
	case *CountAll:
		b.WriteString("COUNT(*)")
	case *Star:
		b.WriteString("*")
	default:
		panic(fmt.Sprintf("cypher: Normalize: unhandled Expr %T", e))
	}
}

// canonLit writes the literal placeholder, binds the next $npN to this
// literal's value, and stamps the literal with that name so the planner
// reads it as a parameter. The walk order is fixed, so normalizing the same
// statement again assigns exactly the same names.
func canonLit(lit *Literal, b *strings.Builder, params map[string]any) {
	name := "$np" + strconv.Itoa(len(params))
	params[name] = lit.Value
	lit.Param = name
	b.WriteString(name)
}
