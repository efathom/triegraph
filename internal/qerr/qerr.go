// Package qerr holds the sentinel errors that classify a statement's
// failure across the layers that see it: the parser that raises it and the
// protocol that reports it. It imports nothing, so a protocol package can
// match a parser error with errors.Is without importing the generated
// parser, and the parser can mark its errors without importing the engine.
package qerr

import "errors"

// ErrSyntax marks a statement that does not parse, or uses a feature the
// grammar refuses: the client's mistake, which no retry fixes.
// cypher.Error unwraps to it.
var ErrSyntax = errors.New("qerr: the statement is not valid Cypher")
