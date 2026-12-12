package bolt

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"time"
)

// Bolt message signatures (4.x/5.x subset, spec §11.1).
const (
	sigHELLO    = 0x01
	sigGOODBYE  = 0x02
	sigRESET    = 0x0F
	sigRUN      = 0x10
	sigBEGIN    = 0x11
	sigCOMMIT   = 0x12
	sigROLLBACK = 0x13
	sigDISCARD  = 0x2F
	sigPULL     = 0x3F
	sigSUCCESS  = 0x70
	sigRECORD   = 0x71
	sigIGNORED  = 0x7E
	sigFAILURE  = 0x7F
)

// magic precedes the version negotiation on every Bolt connection.
var magic = [4]byte{0x60, 0x60, 0xB0, 0x17}

// Version is one Bolt protocol version.
type Version struct{ Major, Minor uint8 }

// supported lists the versions we speak, most preferred first. 4.3 and 4.4
// differ only in features this subset does not implement, so both are
// accepted and answered with the exact version the driver asked for.
var supported = []Version{{4, 4}, {4, 3}, {4, 2}, {4, 1}, {4, 0}}

// IdleTimeout bounds how long a connection may sit without sending a
// message. Without it an idle or wedged peer holds a goroutine, a socket
// and (mid-query) a Badger read transaction forever.
const IdleTimeout = 10 * time.Minute

// Result is one query's row stream.
type Result interface {
	Columns() []string
	Next() bool
	Row() []any
	Err() error
	Close()
}

// Executor compiles and runs Cypher. The single-node and cluster engines
// implement it.
type Executor interface {
	// Run executes one read-only statement outside any transaction; it is
	// for callers other than a Bolt session.
	Run(ctx context.Context, query string, params map[string]any) (Result, error)
	// Begin opens a transaction. A read-only one refuses every write.
	Begin(ctx context.Context, readOnly bool) (Tx, error)
}

// Tx is one transaction: every statement Run in it reads one snapshot
// with the transaction's own earlier writes laid over it, and Commit
// lands all of its writes or none.
//
// The transaction owns the results it returns: Commit drains a result
// nobody finished reading (its writes are the transaction's) and closes
// it, and Rollback closes it.
type Tx interface {
	Run(ctx context.Context, query string, params map[string]any) (Result, error)
	// Commit lands the transaction, returning once it is durably decided,
	// with a bookmark naming the commit.
	Commit(ctx context.Context) (bookmark string, err error)
	// Rollback abandons the transaction. Rolling back a finished one is a
	// no-op.
	Rollback(ctx context.Context) error
}

type Server struct {
	addr string
	ex   Executor
	ln   net.Listener
}

func NewServer(addr string, ex Executor) *Server { return &Server{addr: addr, ex: ex} }

// Listen binds the port so Addr is available before Serve starts.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *Server) Addr() net.Addr { return s.ln.Addr() }

func (s *Server) Serve(ctx context.Context) error {
	if s.ln == nil {
		if err := s.Listen(); err != nil {
			return err
		}
	}
	go func() {
		<-ctx.Done()
		_ = s.ln.Close()
	}()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				return err
			}
		}
		go func() {
			defer func() { _ = c.Close() }()
			// Cancelling the server closes every live connection too, not
			// just the listener: otherwise shutdown waits on idle peers.
			done := make(chan struct{})
			defer close(done)
			go func() {
				select {
				case <-ctx.Done():
					_ = c.Close()
				case <-done:
				}
			}()
			if err := s.session(ctx, c); err != nil && !isDisconnect(err) {
				log.Printf("bolt: session: %v", err)
			}
		}()
	}
}

// isDisconnect reports the ordinary ways a client goes away, which are not
// worth logging.
func isDisconnect(err error) bool {
	return errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed)
}

// session runs the handshake then hands off to the message loop.
func (s *Server) session(ctx context.Context, c net.Conn) error {
	rw := bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c))
	v, err := handshakeServer(rw, c)
	if err != nil {
		return err
	}
	if v == (Version{}) {
		// No common version. The zero reply is the whole answer; anything
		// further on this connection would be spoken in a language neither
		// side agreed to.
		return nil
	}
	return (&conn{rw: rw, ex: s.ex, ctx: ctx, nc: c, version: v}).serve()
}

// handshakeServer reads the magic and four version proposals and replies
// with the version chosen (0 if none match).
//
// From Bolt 4.3 a proposal is a RANGE, not a point: the bytes are
// | 00 | range | minor | major |, offering `minor` down to `minor-range`.
// Every official driver sends ranges, so exact-equality matching rejects
// all of them and the driver reports "connection closed during handshake".
func handshakeServer(rw *bufio.ReadWriter, c net.Conn) (Version, error) {
	if c != nil {
		_ = c.SetReadDeadline(time.Now().Add(30 * time.Second))
		defer func() { _ = c.SetReadDeadline(time.Time{}) }()
	}
	var head [4]byte
	if _, err := io.ReadFull(rw, head[:]); err != nil {
		return Version{}, err
	}
	if head != magic {
		return Version{}, fmt.Errorf("bolt: bad handshake magic %#x", head)
	}
	var props [16]byte
	if _, err := io.ReadFull(rw, props[:]); err != nil {
		return Version{}, err
	}
	var chosen Version
	for i := 0; i < 4 && chosen == (Version{}); i++ {
		word := binary.BigEndian.Uint32(props[i*4 : i*4+4])
		chosen = pick(word)
	}
	var out [4]byte
	if chosen != (Version{}) {
		binary.BigEndian.PutUint32(out[:], uint32(chosen.Minor)<<8|uint32(chosen.Major))
	}
	if _, err := rw.Write(out[:]); err != nil {
		return Version{}, err
	}
	return chosen, rw.Flush()
}

// pick resolves one proposal word to the best version we support, or the
// zero Version when the proposal covers none.
func pick(word uint32) Version {
	major := uint8(word)
	minor := uint8(word >> 8)
	span := uint8(word >> 16)
	if major == 0 {
		return Version{}
	}
	for back := 0; back <= int(span); back++ {
		if int(minor)-back < 0 {
			break
		}
		want := Version{Major: major, Minor: minor - uint8(back)}
		for _, v := range supported {
			if v == want {
				return v
			}
		}
	}
	return Version{}
}
