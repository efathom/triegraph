package rpc

import (
	"context"
	"encoding/binary"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/kv"
)

// MaxReadRowsBytes bounds one ReadRows answer, keys and values together,
// well inside the 32 MiB frame. A scan that reaches it stops there and says
// so (more); the caller continues from the last key.
const MaxReadRowsBytes = 8 << 20

// MaxReadRowsKeys caps the point reads one request may ask for.
const MaxReadRowsKeys = 4096

// errRowsFull stops a scan at the size bound.
var errRowsFull = errors.New("rpc: read rows answer is full")

// ReadRows returns raw rows of one partition at the request's timestamp,
// after settling the partition there.
func (s *ExpansionService) ReadRows(ctx context.Context, req *ReadRowsRequest) (*ReadRowsResponse, error) {
	pid := req.GetPid()
	inPartition := func(k []byte) bool {
		return len(k) >= 4 && binary.BigEndian.Uint32(k) == pid
	}
	keys, prefix := req.GetKeys(), req.GetPrefix()
	switch {
	case len(keys) > 0 && len(prefix) > 0:
		return nil, status.Error(codes.InvalidArgument, "rpc: ReadRows takes keys or a prefix, not both")
	case len(keys) == 0 && len(prefix) == 0:
		return nil, status.Error(codes.InvalidArgument, "rpc: ReadRows needs keys or a prefix")
	case len(keys) > MaxReadRowsKeys:
		return nil, status.Errorf(codes.InvalidArgument, "rpc: ReadRows of %d keys exceeds the %d cap",
			len(keys), MaxReadRowsKeys)
	case len(prefix) > 0 && !inPartition(prefix):
		return nil, status.Errorf(codes.InvalidArgument, "rpc: prefix %x is not in partition %d", prefix, pid)
	}
	for _, k := range keys {
		if !inPartition(k) {
			return nil, status.Errorf(codes.InvalidArgument, "rpc: key %x is not in partition %d", k, pid)
		}
	}
	if err := s.settle(ctx, pid, req.GetReadTs()); err != nil {
		return nil, err
	}

	out := &ReadRowsResponse{}
	size := 0
	add := func(k, v []byte) {
		size += len(k) + len(v)
		// Copied: the store may reuse the buffers it hands to a scan.
		out.Rows = append(out.Rows, &RowPb{Key: append([]byte(nil), k...), Value: append([]byte(nil), v...)})
	}
	if len(prefix) > 0 {
		var seek []byte
		if after := req.GetStartAfter(); len(after) > 0 {
			seek = append(append([]byte(nil), after...), 0) // the first key after it
		}
		err := s.local.RowScan(req.GetReadTs(), pid, prefix, seek, func(k, v []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if size >= MaxReadRowsBytes && len(out.Rows) > 0 {
				out.More = true
				return errRowsFull
			}
			add(k, v)
			return nil
		})
		if err != nil && !errors.Is(err, errRowsFull) {
			return nil, rowsError(pid, err)
		}
		return out, nil
	}
	for _, k := range keys {
		v, ok, err := s.local.RowGet(req.GetReadTs(), pid, k)
		if err != nil {
			return nil, rowsError(pid, err)
		}
		if ok {
			add(k, v)
		}
	}
	return out, nil
}

// rowsError passes a status through and reports anything else as the
// store failing, never as an empty answer.
func rowsError(pid uint32, err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, kv.ErrSnapshotTooOld) {
		// The read timestamp fell below this node's discard point, which
		// another node's transaction does not pin here. Retryable from a
		// new start, and said so -- never answered from what survived.
		return status.Errorf(codes.Aborted, "rpc: partition %d: snapshot too old: %v", pid, err)
	}
	return status.Errorf(codes.Internal, "rpc: read rows of partition %d: %v", pid, err)
}
