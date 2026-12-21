package raftdb

import (
	"bytes"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The node identity is kept here as well as in the data store, so losing
// either directory alone is detected; and it is not raft state: a store
// holding only it holds none.
func TestTheIdentityIsKeptAndIsNotRaftState(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := db.Identity(); err != nil || ok {
		t.Fatalf("a new store has an identity (%v, %v)", ok, err)
	}
	if held, err := db.HoldsRaftState(); err != nil || held {
		t.Fatalf("a new store holds raft state (%v, %v)", held, err)
	}
	if err := db.SetIdentity([]byte("node-1-inc")); err != nil {
		t.Fatal(err)
	}
	if held, err := db.HoldsRaftState(); err != nil || held {
		t.Errorf("a store holding only its identity holds raft state (%v, %v)", held, err)
	}
	st, err := db.Storage(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1)}); err != nil {
		t.Fatal(err)
	}
	if held, err := db.HoldsRaftState(); err != nil || !held {
		t.Errorf("a store with a HardState holds no raft state (%v, %v)", held, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if v, ok, err := db.Identity(); err != nil || !ok || !bytes.Equal(v, []byte("node-1-inc")) {
		t.Errorf("identity after a reopen = %q (%v, %v)", v, ok, err)
	}
}
