package cypher

import (
	"fmt"

	"github.com/antlr4-go/antlr/v4"

	"triegraph/internal/qerr"
)

// Kind classifies parse failures for Bolt mapping (syntax vs
// unsupported-feature, spec §8.2).
type Kind uint8

const (
	KindSyntax Kind = iota
	KindUnsupported
)

// Error is a parse failure carrying a 1-based line and column, ready to
// report to the client as-is.
//
// ANTLR's own convention is mixed — lines are 1-based, columns 0-based — so
// both are normalized to 1-based where an Error is constructed, never in
// the formatter. Adding one to both here reported every line number one
// too high.
type Error struct {
	Kind Kind
	Line int // 1-based
	Col  int // 1-based
	Msg  string
}

// Unwrap marks every parser error as qerr.ErrSyntax, which is how the
// Bolt layer recognises the statement's own fault without its text.
func (e *Error) Unwrap() error { return qerr.ErrSyntax }

func (e *Error) Error() string {
	what := "syntax error"
	if e.Kind == KindUnsupported {
		what = "unsupported feature"
	}
	return fmt.Sprintf("%s at %d:%d: %s", what, e.Line, e.Col, e.Msg)
}

// unsupported marks an M1-out-of-scope construct (spec §8.1) at the
// rule's start-token position.
func unsupported(ctx antlr.ParserRuleContext, what string) *Error {
	return &Error{
		Kind: KindUnsupported,
		Line: ctx.GetStart().GetLine(),       // ANTLR lines are 1-based
		Col:  ctx.GetStart().GetColumn() + 1, // ANTLR columns are 0-based
		Msg:  what,
	}
}
