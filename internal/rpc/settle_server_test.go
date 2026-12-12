package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/index"
)

// settleLog records, in order, every settle and every read the expansion
// service asks of its store.
type settleLog struct {
	fakeLocal
	mu        sync.Mutex
	events    []string
	settleErr error
}

func (s *settleLog) note(e string) {
	s.mu.Lock()
	s.events = append(s.events, e)
	s.mu.Unlock()
}

func (s *settleLog) Settle(_ context.Context, pid uint32, ts uint64) error {
	s.note(fmt.Sprintf("settle %d@%d", pid, ts))
	return s.settleErr
}
func (s *settleLog) AdjCursor(ts uint64, pid uint32, vid uint64, et uint16, out bool) (index.Cursor, error) {
	s.note(fmt.Sprintf("read %d@%d", pid, ts))
	return s.fakeLocal.AdjCursor(ts, pid, vid, et, out)
}
func (s *settleLog) LabelVertices(ts uint64, pid uint32, label uint16) ([]uint64, error) {
	s.note(fmt.Sprintf("read %d@%d", pid, ts))
	return s.fakeLocal.LabelVertices(ts, pid, label)
}
func (s *settleLog) VertexExists(ts uint64, pid uint32, vid uint64) (bool, error) {
	s.note(fmt.Sprintf("read %d@%d", pid, ts))
	return true, nil
}
func (s *settleLog) VertexHasLabel(ts uint64, pid uint32, vid uint64, label uint16) (bool, error) {
	s.note(fmt.Sprintf("read %d@%d", pid, ts))
	return true, nil
}
func (s *settleLog) RowGet(ts uint64, pid uint32, key []byte) ([]byte, bool, error) {
	s.note(fmt.Sprintf("read %d@%d", pid, ts))
	return nil, false, nil
}
func (s *settleLog) RowScan(ts uint64, pid uint32, prefix, seek []byte, fn func(k, v []byte) error) error {
	s.note(fmt.Sprintf("read %d@%d", pid, ts))
	return nil
}

// expandStream drives ExpansionService.Expand with a fixed list of requests.
type expandStream struct {
	grpc.ServerStream
	ctx  context.Context
	reqs []*ExpandRequest
	sent []*ExpandResponse
}

func (e *expandStream) Context() context.Context { return e.ctx }
func (e *expandStream) Recv() (*ExpandRequest, error) {
	if len(e.reqs) == 0 {
		return nil, io.EOF
	}
	r := e.reqs[0]
	e.reqs = e.reqs[1:]
	return r, nil
}
func (e *expandStream) Send(r *ExpandResponse) error {
	e.sent = append(e.sent, r)
	return nil
}

// Every expansion RPC that reads a partition at a timestamp settles that
// partition at that timestamp first, on the serving node: the querying
// node does not host it and cannot settle it.
func TestExpansionRPCsSettleAtTheRequestTSBeforeReading(t *testing.T) {
	ctx := context.Background()
	calls := map[string]func(*ExpansionService, uint64) error{
		"ExpandBatch": func(s *ExpansionService, ts uint64) error {
			_, err := s.ExpandBatch(ctx, &ExpandBatchRequest{Pid: 2, Out: true, Etypes: []uint32{1},
				Vids: []uint64{1}, ReadTs: ts})
			return err
		},
		"ScanLabel": func(s *ExpansionService, ts uint64) error {
			_, err := s.ScanLabel(ctx, &ScanLabelRequest{Pid: 2, Label: 3, ReadTs: ts})
			return err
		},
		"FetchVertexMeta": func(s *ExpansionService, ts uint64) error {
			_, err := s.FetchVertexMeta(ctx, &FetchVertexMetaRequest{Pid: 2, Vids: []uint64{1},
				Labels: []uint32{3}, ReadTs: ts})
			return err
		},
		"ReadRows keys": func(s *ExpansionService, ts uint64) error {
			_, err := s.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Keys: [][]byte{{0, 0, 0, 2, 4}}, ReadTs: ts})
			return err
		},
		"ReadRows prefix": func(s *ExpansionService, ts uint64) error {
			_, err := s.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Prefix: []byte{0, 0, 0, 2}, ReadTs: ts})
			return err
		},
		"Expand": func(s *ExpansionService, ts uint64) error {
			return s.Expand(&expandStream{ctx: ctx, reqs: []*ExpandRequest{{Req: &ExpandRequest_Open{
				Open: &OpenCursor{Pid: 2, Vid: 1, Out: true, Etypes: []uint32{1}, ReadTs: ts}}}}})
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			l := &settleLog{}
			if err := call(NewExpansionService(l), 40); err != nil {
				t.Fatal(err)
			}
			if len(l.events) < 2 || l.events[0] != "settle 2@40" || !strings.HasPrefix(l.events[1], "read 2") {
				t.Errorf("events %q: want partition 2 settled at 40, then read", l.events)
			}
			for _, e := range l.events[1:] {
				if e != "read 2@40" {
					t.Errorf("events %q: want every read at the request's timestamp", l.events)
					break
				}
			}

			// Unmanaged: no timestamp, nothing to settle.
			l = &settleLog{}
			if err := call(NewExpansionService(l), 0); err != nil {
				t.Fatal(err)
			}
			for _, e := range l.events {
				if strings.HasPrefix(e, "settle") {
					t.Errorf("events %q: settled a read at latest", l.events)
				}
			}

			// A partition that cannot be settled is not read.
			l = &settleLog{settleErr: errors.New("no quorum")}
			err := call(NewExpansionService(l), 40)
			if err == nil {
				t.Fatalf("events %q: a failed settle was not reported", l.events)
			}
			if len(l.events) != 1 {
				t.Errorf("events %q: read after a failed settle", l.events)
			}
			if code := status.Code(err); code != codes.Unavailable {
				t.Errorf("code %v (%v): want Unavailable, so the caller retries", code, err)
			}
		})
	}
}

// A settle that runs out of time is a retryable timeout that names the
// read gate, not an internal error.
func TestASettleTimeoutIsADeadlineExceededNamingTheReadGate(t *testing.T) {
	l := &settleLog{settleErr: fmt.Errorf("held back by a transaction's lock: %w", context.DeadlineExceeded)}
	_, err := NewExpansionService(l).ScanLabel(context.Background(),
		&ScanLabelRequest{Pid: 2, Label: 3, ReadTs: 40})
	if code := status.Code(err); code != codes.DeadlineExceeded {
		t.Fatalf("code %v (%v): want DeadlineExceeded", code, err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, ErrReadGateTimeout.Error()) {
		t.Errorf("%q: want the message to name the read gate", msg)
	}
}
