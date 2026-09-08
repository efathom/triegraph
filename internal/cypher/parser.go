package cypher

import (
	"errors"
	"fmt"

	"github.com/antlr4-go/antlr/v4"

	"triegraph/internal/cypher/parser"
)

// MaxQueryBytes bounds the query text Parse will accept. Parse is the
// network-facing entry point, so it refuses oversized input before doing
// any lexing or parsing work rather than letting request size translate
// directly into server CPU.
//
// Real Cypher is three orders of magnitude smaller than this — the LDBC SNB
// Interactive queries are a few hundred bytes — and anything approaching the
// limit should be using parameters, which is what Normalize rewards.
//
// This limit does NOT bound Parse's cost on its own, and an earlier version
// of this comment claimed otherwise ("roughly 7 µs/byte ... about half a
// second of CPU"). Measured on nested brackets, the cost is superlinear:
// 3,719 bytes take 3.9 s, 8,000 take 31 s, and 20,000 take 6m19s. No byte
// cap can bound a superlinear cost, which is what MaxNestingDepth is for.
const MaxQueryBytes = 64 << 10 // 64 KiB

// MaxNestingDepth bounds how deeply brackets may nest in a query.
//
// ANTLR's adaptive prediction degrades superlinearly on deeply nested
// delimiters, and Parse compounds it by retrying in full-LL mode after an
// SLL syntax error. A few kilobytes of "[[[[..." is minutes of CPU on one
// request, which on a network-facing parser is a denial of service.
//
// 100 is far above anything a person writes. The deepest query anywhere in
// this repository, fuzz seeds included, nests four — `CREATE (a {k: $p,
// j: [1, {z: 2}]})`. A query that reaches a hundred is machine-generated or
// hostile, and either way is better refused than served.
const MaxNestingDepth = 100

// Parse lowers Cypher text to the Triegraph AST (M1 surface, spec §8.1).
// SLL prediction first, then LL for valid inputs that need adaptive
// prediction. Errors are classified (syntax vs unsupported) and carry
// 1-based line/column positions.
//
// Both passes run with bailStrategy, which stops at the first syntax error
// instead of recovering from it (see strategy.go). That is not just an
// optimization — it is what keeps parse cost linear in the input. The
// default strategy recovers at every level of the rule-invocation stack,
// and each recovery calls GetErrorRecoverySet, which walks that entire
// stack to build a follow set. On deeply nested input (a few thousand
// unclosed parentheses, say) that is quadratic: 4 KB of "(" took 20
// seconds and 16 KB took over five minutes before this changed.
//
// Nothing is lost by bailing. Only the FIRST syntax error is ever reported
// — errorCollector keeps it and parseWith returns immediately — so every
// tree the parser rebuilt after that point was discarded anyway.
func Parse(text string) (*Statement, error) {
	if len(text) > MaxQueryBytes {
		return nil, &Error{
			Kind: KindSyntax,
			Line: 1,
			Col:  1,
			Msg: fmt.Sprintf("query is too large: %d bytes, limit is %d",
				len(text), MaxQueryBytes),
		}
	}
	if st, err := parseWith(text, antlr.PredictionModeSLL); err == nil {
		return st, nil
	} else {
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindSyntax {
			return nil, err
		}
	}
	// SLL can reject input that full LL accepts, so a syntax error from the
	// fast pass is retried before it is believed.
	return parseWith(text, antlr.PredictionModeLL)
}

// nestingDepth reports the deepest run of open bracket TOKENS.
//
// It counts (, [ and { together rather than matching each opener to its own
// closer. Depth is what costs prediction time, and an input that mixes them
// is exactly the adversarial shape this guards; checking that brackets
// balance is the parser's job, not this one's.
func nestingDepth(tokens *antlr.CommonTokenStream) int {
	tokens.Fill()
	depth, deepest := 0, 0
	for _, t := range tokens.GetAllTokens() {
		switch t.GetTokenType() {
		case parser.CypherLexerLPAREN, parser.CypherLexerLBRACK, parser.CypherLexerLBRACE:
			depth++
			if depth > deepest {
				deepest = depth
			}
		case parser.CypherLexerRPAREN, parser.CypherLexerRBRACK, parser.CypherLexerRBRACE:
			if depth > 0 {
				depth--
			}
		}
	}
	return deepest
}

func parseWith(text string, mode int) (*Statement, error) {
	is := antlr.NewInputStream(text)
	lexer := parser.NewCypherLexer(is)
	elist := &errorCollector{}
	lexer.RemoveErrorListeners()
	lexer.AddErrorListener(elist)
	tokens := antlr.NewCommonTokenStream(lexer, antlr.TokenDefaultChannel)

	// Depth is checked on the TOKEN stream, after lexing and before parsing.
	//
	// Lexing is linear and cheap; it is the parser's adaptive prediction that
	// degrades superlinearly. Checking here rather than over the raw bytes is
	// what makes the check EXACT: a byte scanner has to guess where string
	// literals, escapes and comments begin and end, and every guess that
	// disagrees with the real lexer is a hole. Two earlier versions of this
	// guard scanned bytes, and the fuzzer walked through both — first an
	// unterminated quote that hid the brackets after it, then a quote pair
	// the lexer did not agree was a literal at all.
	if d := nestingDepth(tokens); d > MaxNestingDepth {
		return nil, &Error{
			Kind: KindSyntax,
			Line: 1,
			Col:  1,
			Msg: fmt.Sprintf("query nests brackets %d deep, limit is %d",
				d, MaxNestingDepth),
		}
	}
	tokens.Seek(0)

	p := parser.NewCypherParser(tokens)
	p.RemoveErrorListeners()
	p.AddErrorListener(elist)
	p.SetErrorHandler(newBailStrategy())
	p.GetInterpreter().SetPredictionMode(mode)

	tree := p.Script()
	if elist.err != nil {
		return nil, elist.err
	}
	// BailErrorStrategy reports the failure on the recognizer rather than
	// through the listener when it aborts before ReportError runs, so the
	// recognizer is the backstop for a parse that produced no diagnostic.
	if p.HasError() {
		return nil, syntaxErrorAt(p.GetCurrentToken())
	}
	root, ok := tree.(*parser.ScriptContext)
	if !ok {
		return nil, &Error{Kind: KindSyntax, Line: 1, Col: 1, Msg: "unparseable input"}
	}

	b := &astBuilder{BaseCypherParserVisitor: &parser.BaseCypherParserVisitor{}}
	out := b.VisitScript(root)
	if b.err != nil {
		return nil, b.err
	}
	st, ok := out.(*Statement)
	if !ok {
		return nil, &Error{Kind: KindSyntax, Line: 1, Col: 1, Msg: "unparseable input"}
	}
	return st, nil
}

// syntaxErrorAt builds a positioned error from the token the parser stopped
// on, for the paths where no listener diagnostic was produced.
func syntaxErrorAt(tok antlr.Token) *Error {
	e := &Error{Kind: KindSyntax, Line: 1, Col: 1, Msg: "invalid syntax"}
	if tok != nil {
		e.Line = tok.GetLine()      // ANTLR lines are 1-based
		e.Col = tok.GetColumn() + 1 // ANTLR columns are 0-based
	}
	return e
}

// errorCollector captures the first syntax error from the lexer or parser.
type errorCollector struct {
	*antlr.DefaultErrorListener
	err *Error
}

func (c *errorCollector) SyntaxError(_ antlr.Recognizer, _ interface{}, line, column int, msg string, _ antlr.RecognitionException) {
	if c.err == nil {
		// ANTLR reports 1-based lines and 0-based columns; Error stores
		// both 1-based.
		c.err = &Error{Kind: KindSyntax, Line: line, Col: column + 1, Msg: msg}
	}
}
