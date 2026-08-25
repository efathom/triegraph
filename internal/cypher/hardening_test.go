package cypher

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Parse is the network-facing entry point, so its cost must stay bounded by
// the input size. ANTLR's DefaultErrorStrategy recovers at every level of
// the rule-invocation stack, and each recovery walks that whole stack to
// build a follow set — quadratic in the nesting depth. A few KB of unclosed
// delimiters used to cost minutes of CPU:
//
//	   263 B -> 100 ms
//	 1,031 B -> 1.29 s
//	 4,103 B -> 20.6 s
//	16,391 B -> 5 m 41 s
//
// The recovery work was pure waste: only the first syntax error is ever
// reported, so everything the parser rebuilt after it was discarded.
func TestParseCostIsBoundedOnMalformedInput(t *testing.T) {
	for _, shape := range []struct{ name, tok string }{
		{"unclosed-parens", "("},
		{"unclosed-brackets", "["},
		{"unclosed-braces", "{"},
		{"unclosed-node-patterns", "(a"},
	} {
		t.Run(shape.name, func(t *testing.T) {
			q := "RETURN " + strings.Repeat(shape.tok, 4096)
			done := make(chan time.Duration, 1)
			go func() {
				start := time.Now()
				_, _ = Parse(q)
				done <- time.Since(start)
			}()
			select {
			case d := <-done:
				t.Logf("%d bytes parsed in %v", len(q), d.Round(time.Millisecond))
			case <-time.After(2 * time.Second):
				t.Fatalf("Parse of %d bytes of %q did not finish in 2s", len(q), shape.tok)
			}
		})
	}
}

// Cost must not blow up superlinearly as the input grows.
func TestParseCostGrowsSublinearlyInDepth(t *testing.T) {
	measure := func(n int) time.Duration {
		q := "RETURN " + strings.Repeat("(", n)
		start := time.Now()
		_, _ = Parse(q)
		return time.Since(start)
	}
	measure(256) // warm the DFA cache so the first call is not the outlier
	small := measure(512)
	large := measure(4096)
	// 8x the input under a quadratic parser is ~64x the time. Allow a
	// generous 16x for linear-with-noise on a loaded CI box.
	if large > 16*small+50*time.Millisecond {
		t.Errorf("8x input took %v vs %v (%.1fx) — cost is superlinear in depth",
			large, small, float64(large)/float64(small))
	}
}

// Bailing on the first error must not cost error quality: the classified
// kind and the 1-based position are what the Bolt layer reports.
func TestSyntaxErrorsKeepPosition(t *testing.T) {
	for _, tc := range []struct{ query, wantIn string }{
		{"RETURN (", "1:"},
		{"MATCH (n RETURN n", "1:"},
		{"MATCH (n) RETURN", "1:"},
		{"RETURN 1 +", "1:"},
	} {
		_, err := Parse(tc.query)
		if err == nil {
			t.Errorf("Parse(%q) = nil error, want a syntax error", tc.query)
			continue
		}
		var e *Error
		if !errors.As(err, &e) {
			t.Errorf("Parse(%q) error = %T, want *cypher.Error", tc.query, err)
			continue
		}
		if e.Kind != KindSyntax {
			t.Errorf("Parse(%q) kind = %v, want KindSyntax", tc.query, e.Kind)
		}
		if !strings.Contains(e.Error(), tc.wantIn) {
			t.Errorf("Parse(%q) = %q, want it to carry a position", tc.query, e.Error())
		}
	}
}

// Unsupported-feature errors must still be classified as such rather than
// collapsing into generic syntax errors.
func TestUnsupportedStillClassified(t *testing.T) {
	for _, q := range []string{
		"RETURN CASE WHEN true THEN 1 ELSE 2 END",
		"RETURN [x IN [1,2] | x]",
	} {
		_, err := Parse(q)
		if err == nil {
			t.Errorf("Parse(%q) = nil, want an unsupported-feature error", q)
			continue
		}
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindUnsupported {
			t.Errorf("Parse(%q) = %v, want KindUnsupported", q, err)
		}
	}
}

// A query larger than the accepted maximum is refused before any parsing
// work happens — defence in depth behind the cost fix.
func TestOversizedQueryRejected(t *testing.T) {
	q := strings.Repeat("a", MaxQueryBytes+1)
	start := time.Now()
	_, err := Parse(q)
	if err == nil {
		t.Fatal("oversized query accepted")
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error = %T, want *cypher.Error", err)
	}
	if !strings.Contains(strings.ToLower(e.Msg), "too large") {
		t.Errorf("message = %q, want it to say the query is too large", e.Msg)
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Errorf("rejection took %v; the guard should short-circuit before parsing", d)
	}
}

func TestQueryAtSizeLimitAccepted(t *testing.T) {
	q := "RETURN " + strings.Repeat("1+", (MaxQueryBytes-10)/2) + "1"
	if len(q) > MaxQueryBytes {
		t.Fatalf("test query is %d bytes, over the limit", len(q))
	}
	if _, err := Parse(q); err != nil {
		t.Fatalf("query at the size limit rejected: %v", err)
	}
}
