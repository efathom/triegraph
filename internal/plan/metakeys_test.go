package plan

import (
	"sort"
	"testing"

	"triegraph/internal/catalog"
	"triegraph/internal/cypher"
)

// fixedCat is a catalog with known ids, so the test asserts on ids rather
// than on whatever order a real catalog assigned.
type fixedCat struct {
	labels map[string]uint16
	props  map[string]uint16
}

func (c fixedCat) LabelID(s string) (uint16, bool)  { v, ok := c.labels[s]; return v, ok }
func (c fixedCat) EdgeTypeID(string) (uint16, bool) { return 0, false }
func (c fixedCat) PropID(s string) (uint16, bool)   { v, ok := c.props[s]; return v, ok }
func (c fixedCat) LabelName(uint16) string          { return "" }
func (c fixedCat) EdgeTypeName(uint16) string       { return "" }
func (c fixedCat) PropName(uint16) string           { return "" }

var _ catalog.Catalog = fixedCat{}

func testCat() fixedCat {
	return fixedCat{
		labels: map[string]uint16{"Person": 1, "City": 2},
		props:  map[string]uint16{"name": 10, "age": 11},
	}
}

func TestCollectMetaKeysFindsProjectedProperties(t *testing.T) {
	p := &ProjectOp{
		Input: &Scan{Var: "a", Label: 1},
		Items: []ProjectItem{
			{Alias: "n", Expr: &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "name"}},
			{Alias: "g", Expr: &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "age"}},
		},
	}
	got := CollectMetaKeys(p, testCat())
	if want := []uint16{10, 11}; !sameU16(got.Props, want) {
		t.Errorf("props = %v, want %v", got.Props, want)
	}
}

func TestCollectMetaKeysFindsFilteredProperties(t *testing.T) {
	p := &FilterOp{
		Input: &Scan{Var: "a", Label: 1},
		Pred: &cypher.Comparison{
			Op: ">",
			L:  &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "age"},
			R:  &cypher.Literal{Value: int64(30)},
		},
	}
	got := CollectMetaKeys(p, testCat())
	if want := []uint16{11}; !sameU16(got.Props, want) {
		t.Errorf("props = %v, want %v", got.Props, want)
	}
}

// A LabelFilter node carries ids directly — it is how `(b:Person)` in a
// pattern is planned — and it is the node behind the row-dropping bug.
func TestCollectMetaKeysFindsLabelFilterLabels(t *testing.T) {
	p := &LabelFilter{Input: &Scan{Var: "a", Label: 1}, Var: "b", Labels: []uint16{1, 2}}
	got := CollectMetaKeys(p, testCat())
	if want := []uint16{1, 2}; !sameU16(got.Labels, want) {
		t.Errorf("labels = %v, want %v", got.Labels, want)
	}
}

// A label test written in a WHERE clause is an expression, not a node.
func TestCollectMetaKeysFindsLabelPredicates(t *testing.T) {
	p := &FilterOp{
		Input: &Scan{Var: "a", Label: 1},
		Pred:  &cypher.LabelCheck{Base: &cypher.Variable{Name: "a"}, Labels: []string{"City"}},
	}
	got := CollectMetaKeys(p, testCat())
	if want := []uint16{2}; !sameU16(got.Labels, want) {
		t.Errorf("labels = %v, want %v", got.Labels, want)
	}
}

// Deduplicated and sorted: the set travels in every request, and an
// unstable order would make two identical queries send different bytes.
func TestCollectMetaKeysIsASortedSet(t *testing.T) {
	p := &ProjectOp{
		Input: &FilterOp{
			Input: &Scan{Var: "a", Label: 1},
			Pred: &cypher.Comparison{Op: ">",
				L: &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "age"},
				R: &cypher.Literal{Value: int64(1)}},
		},
		Items: []ProjectItem{
			{Alias: "g", Expr: &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "age"}},
			{Alias: "n", Expr: &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "name"}},
		},
	}
	got := CollectMetaKeys(p, testCat())
	if want := []uint16{10, 11}; !sameU16(got.Props, want) {
		t.Errorf("props = %v, want %v (deduplicated, ascending)", got.Props, want)
	}
	if !sort.SliceIsSorted(got.Props, func(i, j int) bool { return got.Props[i] < got.Props[j] }) {
		t.Errorf("props %v are not sorted", got.Props)
	}
}

// A name the catalog has never seen contributes nothing. EvalExpr already
// answers Null for an unknown property and false for an unknown label, so
// there is no id to fetch and no behaviour to change.
func TestCollectMetaKeysSkipsUnknownNames(t *testing.T) {
	p := &ProjectOp{
		Input: &Scan{Var: "a", Label: 1},
		Items: []ProjectItem{
			{Alias: "x", Expr: &cypher.Property{Base: &cypher.Variable{Name: "a"}, Prop: "nosuchprop"}},
		},
	}
	if got := CollectMetaKeys(p, testCat()); len(got.Props) != 0 {
		t.Errorf("an unknown property name produced ids %v", got.Props)
	}
}

// A query that reads no attributes needs no metadata source at all.
func TestCollectMetaKeysIsEmptyForAnAttributeFreeQuery(t *testing.T) {
	p := &ProjectOp{
		Input: &Scan{Var: "a", Label: 1},
		Items: []ProjectItem{{Alias: "a", Expr: &cypher.Variable{Name: "a"}}},
	}
	if got := CollectMetaKeys(p, testCat()); !got.Empty() {
		t.Errorf("an attribute-free query wants %v", got)
	}
}

// attrVars names the variables one operator reads attributes of — the set
// its prefetch must warm.
func TestAttrVarsNamesTheVariablesAnOperatorReads(t *testing.T) {
	f := &FilterOp{
		Input: &Scan{Var: "a", Label: 1},
		Pred: &cypher.Comparison{Op: "=",
			L: &cypher.Property{Base: &cypher.Variable{Name: "b"}, Prop: "name"},
			R: &cypher.Property{Base: &cypher.Variable{Name: "c"}, Prop: "name"}},
	}
	if want := []string{"b", "c"}; !sameStr(attrVars(f), want) {
		t.Errorf("attrVars = %v, want %v", attrVars(f), want)
	}

	lf := &LabelFilter{Input: &Scan{Var: "a", Label: 1}, Var: "z", Labels: []uint16{1}}
	if want := []string{"z"}; !sameStr(attrVars(lf), want) {
		t.Errorf("attrVars(LabelFilter) = %v, want %v", attrVars(lf), want)
	}
}

func sameU16(got, want []uint16) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func sameStr(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
