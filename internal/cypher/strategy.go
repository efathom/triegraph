package cypher

import "github.com/antlr4-go/antlr/v4"

// bailStrategy stops the parse at the first syntax error instead of
// recovering from it.
//
// Why not antlr.BailErrorStrategy: the one shipped in antlr4-go v4.13.1
// stores a ParseCancellationException on the recognizer, and that type's
// GetMessage panics with "implement me". The inherited ReportError falls
// through to its default branch and calls exactly that, so using the
// upstream strategy turns a syntax error into a process panic.
//
// Why bail at all: DefaultErrorStrategy.Recover calls GetErrorRecoverySet,
// which walks the entire rule-invocation stack to build a follow set, and
// then consumes tokens to resynchronize. On deeply nested input the stack
// is as deep as the nesting, and recovery runs once per level — quadratic.
// A few KB of unclosed parentheses cost seconds; 16 KB cost minutes.
//
// Bailing loses nothing. Parse reports only the FIRST syntax error, so
// everything the default strategy rebuilt after that point was discarded.
type bailStrategy struct {
	*antlr.DefaultErrorStrategy
}

func newBailStrategy() *bailStrategy {
	return &bailStrategy{DefaultErrorStrategy: antlr.NewDefaultErrorStrategy()}
}

// Recover records the failure and stops. The generated rule functions check
// recognizer.HasError() and unwind on their own, so no resynchronization is
// needed. The exception is stored as-is — it is a real RecognitionException
// with a working GetMessage, unlike the upstream strategy's substitute.
func (s *bailStrategy) Recover(recognizer antlr.Parser, e antlr.RecognitionException) {
	recognizer.SetError(e)
}

// RecoverInline refuses to invent a token to continue with.
func (s *bailStrategy) RecoverInline(recognizer antlr.Parser) antlr.Token {
	e := antlr.NewInputMisMatchException(recognizer)
	recognizer.SetError(e)
	return nil
}

// Sync does nothing: the default implementation is the other half of the
// quadratic recovery cost.
func (s *bailStrategy) Sync(antlr.Parser) {}
