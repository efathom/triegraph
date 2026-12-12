package rpc

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/kv"
)

func TestReadRowsAnswersKeysAndPrefixesOfItsPartition(t *testing.T) {
	ctx := context.Background()
	k := func(pid byte, rest string) []byte { return append([]byte{0, 0, 0, pid}, rest...) }
	s := NewExpansionService(&fakeLocal{rows: map[string][]byte{
		string(k(2, "a1")): []byte("1"),
		string(k(2, "a2")): []byte("2"),
		string(k(2, "b1")): []byte("3"),
	}})

	resp, err := s.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Prefix: k(2, "a")})
	if err != nil {
		t.Fatal(err)
	}
	if rows := resp.GetRows(); len(rows) != 2 || string(rows[0].GetKey()) != string(k(2, "a1")) ||
		string(rows[1].GetValue()) != "2" {
		t.Errorf("prefix scan = %v, want a1 and a2 in order", rows)
	}
	resp, err = s.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Keys: [][]byte{k(2, "b1"), k(2, "zz")}})
	if err != nil {
		t.Fatal(err)
	}
	if rows := resp.GetRows(); len(rows) != 1 || string(rows[0].GetValue()) != "3" {
		t.Errorf("point reads = %v, want b1 alone (zz is absent)", rows)
	}

	for name, req := range map[string]*ReadRowsRequest{
		"another partition's key":     {Pid: 2, Keys: [][]byte{k(3, "a1")}},
		"another partition's prefix":  {Pid: 2, Prefix: k(3, "")},
		"a prefix shorter than a pid": {Pid: 2, Prefix: []byte{0, 0}},
		"neither":                     {Pid: 2},
		"both":                        {Pid: 2, Keys: [][]byte{k(2, "a1")}, Prefix: k(2, "a")},
	} {
		if _, err := s.ReadRows(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}

	// A scan past the size bound comes back in parts, each continuing
	// after the last key of the one before.
	big := map[string][]byte{}
	val := make([]byte, 1<<20)
	for i := 0; i < 20; i++ {
		big[string(k(2, string(rune('a'+i))))] = val
	}
	s = NewExpansionService(&fakeLocal{rows: big})
	var got int
	var after []byte
	for parts := 0; ; parts++ {
		if parts > 20 {
			t.Fatal("the scan never finished")
		}
		resp, err := s.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Prefix: k(2, ""), StartAfter: after})
		if err != nil {
			t.Fatal(err)
		}
		rows := resp.GetRows()
		if len(rows) == 0 {
			t.Fatal("an empty part")
		}
		got += len(rows)
		after = rows[len(rows)-1].GetKey()
		if !resp.GetMore() {
			if parts == 0 {
				t.Error("20 MiB came back in one answer")
			}
			break
		}
	}
	if got != 20 {
		t.Errorf("the parts held %d rows, want 20", got)
	}

	// A read below the store's discard point is a retryable abort that
	// names it, never an empty or Internal answer.
	tooOld := NewExpansionService(&fakeLocal{err: fmt.Errorf("kv: read at ts 5: %w", kv.ErrSnapshotTooOld)})
	_, err = tooOld.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Prefix: k(2, "")})
	if status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "snapshot too old") {
		t.Errorf("a read below the discard point = %v, want Aborted naming the snapshot too old", err)
	}

	failing := NewExpansionService(&fakeLocal{err: errBoom})
	if _, err := failing.ReadRows(ctx, &ReadRowsRequest{Pid: 2, Prefix: k(2, "")}); status.Code(err) != codes.Internal {
		t.Errorf("a failed read = %v, want Internal, never an empty answer", err)
	}
}
