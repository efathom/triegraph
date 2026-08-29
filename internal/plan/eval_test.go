package plan

import (
	"math"
	"testing"

	"triegraph/internal/cypher"
	"triegraph/internal/exec"
)

// The expression evaluator decides what a WHERE clause MEANS, and it is a
// set of pure functions over values — the cheapest thing in the tree to pin
// down and, until these tests, entirely unexercised by this package's own
// suite. Everything below is table-driven against EvalExpr, which is the one
// entry point the compiled Filter and Project operators go through.

// lit builds the parameterised literal Normalize produces. Reading a literal
// directly would pin a cached plan to whichever literals built it, so the
// evaluator only ever sees a parameter reference.
func lit(name string, v any) cypher.Expr {
	return &cypher.Literal{Param: name, Value: v}
}

func evalEnv(params map[string]any) Env { return Env{Params: params} }

func TestEvalArithmetic(t *testing.T) {
	params := map[string]any{
		"a": int64(7), "b": int64(2),
		"f": 2.5, "g": 0.5,
		"s": "foo", "t": "bar",
	}
	for _, tc := range []struct {
		name string
		op   string
		l, r string
		want exec.Value
	}{
		{"int add", "+", "a", "b", exec.Int(9)},
		{"int subtract", "-", "a", "b", exec.Int(5)},
		{"int multiply", "*", "a", "b", exec.Int(14)},
		{"int modulo", "%", "a", "b", exec.Int(1)},
		// Division and exponentiation leave the integers: 7/2 is 3.5, not 3.
		{"division is float", "/", "a", "b", exec.Float(3.5)},
		{"float add", "+", "f", "g", exec.Float(3)},
		{"string concatenation", "+", "s", "t", exec.Str("foobar")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &cypher.Binary{Op: tc.op, L: lit(tc.l, nil), R: lit(tc.r, nil)}
			got, err := EvalExpr(e, exec.Row{}, evalEnv(params))
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("%s = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

// Arithmetic on a null is null, never zero. A null that arithmetic quietly
// turned into 0 would pass a `> 0` filter's negation and change which rows a
// query returns.
func TestEvalArithmeticOnNullIsNull(t *testing.T) {
	params := map[string]any{"a": int64(1)}
	for _, op := range []string{"+", "-", "*", "/", "%", "^"} {
		e := &cypher.Binary{Op: op, L: lit("a", nil), R: lit("missing", nil)}
		got, err := EvalExpr(e, exec.Row{}, evalEnv(params))
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		if !got.IsNull() {
			t.Errorf("%v %s null = %v, want null", params["a"], op, got)
		}
	}
}

// Division by zero must not panic and must not produce an infinity that a
// later comparison would treat as an ordinary number.
func TestEvalDivisionByZero(t *testing.T) {
	params := map[string]any{"a": int64(1), "z": int64(0)}
	got, err := EvalExpr(&cypher.Binary{Op: "/", L: lit("a", nil), R: lit("z", nil)},
		exec.Row{}, evalEnv(params))
	if err != nil {
		// An error is an acceptable answer; a silent infinity is not.
		return
	}
	if f, ok := got.AsFloat(); ok && math.IsInf(f, 0) {
		t.Error("division by zero produced an infinity rather than null or an error")
	}
}

// Three-valued logic. AND short-circuits on a false left operand even when
// the right is null, because false AND anything is false — and OR mirrors
// it. Getting this wrong turns a null property into a dropped row.
func TestEvalBooleanThreeValuedLogic(t *testing.T) {
	params := map[string]any{"T": true, "F": false}
	for _, tc := range []struct {
		name string
		op   string
		l, r string
		want exec.Value
	}{
		{"true and true", "AND", "T", "T", exec.Bool(true)},
		{"true and false", "AND", "T", "F", exec.Bool(false)},
		{"false and null short-circuits", "AND", "F", "n", exec.Bool(false)},
		{"true and null is null", "AND", "T", "n", exec.Null()},
		{"true or null short-circuits", "OR", "T", "n", exec.Bool(true)},
		{"false or null is null", "OR", "F", "n", exec.Null()},
		{"false or true", "OR", "F", "T", exec.Bool(true)},
		{"xor", "XOR", "T", "F", exec.Bool(true)},
		{"xor with null is null", "XOR", "T", "n", exec.Null()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &cypher.Binary{Op: tc.op, L: lit(tc.l, nil), R: lit(tc.r, nil)}
			got, err := EvalExpr(e, exec.Row{}, evalEnv(params))
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("%s = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestEvalComparisons(t *testing.T) {
	params := map[string]any{
		"one": int64(1), "two": int64(2),
		"abc": "abc", "abd": "abd",
	}
	for _, tc := range []struct {
		op   string
		l, r string
		want bool
	}{
		{"=", "one", "one", true},
		{"=", "one", "two", false},
		{"<>", "one", "two", true},
		{"<", "one", "two", true},
		{"<=", "one", "one", true},
		{">", "two", "one", true},
		{">=", "one", "two", false},
		// Strings order lexicographically, which is what makes the
		// fixed-width ISO-8601 date encoding comparable with `<`.
		{"<", "abc", "abd", true},
		{">", "abd", "abc", true},
	} {
		t.Run(tc.op+" "+tc.l+" "+tc.r, func(t *testing.T) {
			e := &cypher.Comparison{Op: tc.op, L: lit(tc.l, nil), R: lit(tc.r, nil)}
			got, err := EvalExpr(e, exec.Row{}, evalEnv(params))
			if err != nil {
				t.Fatal(err)
			}
			b, ok := got.AsBool()
			if !ok {
				t.Fatalf("comparison returned %v, not a boolean", got)
			}
			if b != tc.want {
				t.Errorf("%s %s %s = %v, want %v", tc.l, tc.op, tc.r, b, tc.want)
			}
		})
	}
}

// A comparison against null is null, not false. The difference shows in
// NOT: NOT(null) is null and drops the row, while NOT(false) is true and
// keeps it.
func TestEvalComparisonWithNullIsNull(t *testing.T) {
	params := map[string]any{"one": int64(1)}
	for _, op := range []string{"=", "<>", "<", "<=", ">", ">="} {
		e := &cypher.Comparison{Op: op, L: lit("one", nil), R: lit("missing", nil)}
		got, err := EvalExpr(e, exec.Row{}, evalEnv(params))
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		if !got.IsNull() {
			t.Errorf("1 %s null = %v, want null", op, got)
		}
	}
}

func TestEvalUnary(t *testing.T) {
	params := map[string]any{"T": true, "i": int64(3), "f": 1.5}
	for _, tc := range []struct {
		name string
		op   string
		arg  string
		want exec.Value
	}{
		{"not true", "NOT", "T", exec.Bool(false)},
		{"not null is null", "NOT", "missing", exec.Null()},
		{"negate int", "-", "i", exec.Int(-3)},
		{"negate float", "-", "f", exec.Float(-1.5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EvalExpr(&cypher.Unary{Op: tc.op, X: lit(tc.arg, nil)},
				exec.Row{}, evalEnv(params))
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("%s = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestEvalIsNull(t *testing.T) {
	params := map[string]any{"set": int64(1)}
	for _, tc := range []struct {
		name string
		arg  string
		not  bool
		want bool
	}{
		{"IS NULL on null", "missing", false, true},
		{"IS NULL on a value", "set", false, false},
		{"IS NOT NULL on null", "missing", true, false},
		{"IS NOT NULL on a value", "set", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EvalExpr(&cypher.IsNull{X: lit(tc.arg, nil), Not: tc.not},
				exec.Row{}, evalEnv(params))
			if err != nil {
				t.Fatal(err)
			}
			if b, ok := got.AsBool(); !ok || b != tc.want {
				t.Errorf("%s = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

// An aggregate outside a projection is refused rather than evaluated to
// null. Silently evaluating it would let `WHERE count(*) > 1` parse, plan
// and return the wrong rows.
func TestEvalRefusesAggregatesOutsideAProjection(t *testing.T) {
	if _, err := EvalExpr(&cypher.CountAll{}, exec.Row{}, evalEnv(nil)); err == nil {
		t.Error("count(*) evaluated as a scalar instead of being refused")
	}
}

// A list is not a scalar. Returning null here would make `WHERE x = [1,2]`
// quietly false rather than an error the user can act on.
func TestEvalRefusesAListAsAScalar(t *testing.T) {
	if _, err := EvalExpr(&cypher.ListLit{}, exec.Row{}, evalEnv(nil)); err == nil {
		t.Error("a list literal evaluated as a scalar instead of being refused")
	}
}

// A variable reads from the row, and an unbound one is null rather than an
// error: OPTIONAL MATCH legitimately leaves variables unbound.
func TestEvalVariableReadsTheRow(t *testing.T) {
	row := exec.Row{"v": exec.VID(42)}
	got, err := EvalExpr(&cypher.Variable{Name: "v"}, row, evalEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if vid, ok := got.AsVID(); !ok || vid != 42 {
		t.Errorf("variable v = %v, want vertex 42", got)
	}
	got, err = EvalExpr(&cypher.Variable{Name: "absent"}, row, evalEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if !got.IsNull() {
		t.Errorf("unbound variable = %v, want null", got)
	}
}
