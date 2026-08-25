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
// The limit is sized from the measured worst case. Parse costs roughly
// 7 µs/byte on adversarial input (deeply nested or unclosed delimiters),
// so 64 KiB caps one request at about half a second of CPU. Real Cypher is
// three orders of magnitude smaller than this — the LDBC SNB Interactive
// queries are a few hundred bytes — and anything approaching the limit
// should be using parameters, which is what Normalize rewards.
const MaxQueryBytes = 64 << 10 // 64 KiB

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

func parseWith(text string, mode int) (*Statement, error) {
	is := antlr.NewInputStream(text)
	lexer := parser.NewCypherLexer(is)
	elist := &errorCollector{}
	lexer.RemoveErrorListeners()
	lexer.AddErrorListener(elist)
	tokens := antlr.NewCommonTokenStream(lexer, antlr.TokenDefaultChannel)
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
