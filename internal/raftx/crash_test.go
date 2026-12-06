package raftx

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// crashingStorage models a process killed after its first `limit` durable
// writes: every write after that never reaches the disk. Each method call
// is one write, because each is one commit to the store underneath; a call
// that would cross the limit fails instead, which stops the group the way
// a SIGKILL would have stopped the process.
type crashingStorage struct {
	Storage
	mu      sync.Mutex
	limit   int
	writes  int
	crashed bool
}

func (c *crashingStorage) write(fn func() error) error {
	c.mu.Lock()
	if c.writes >= c.limit {
		c.crashed = true
		c.mu.Unlock()
		return errors.New("crashed")
	}
	c.writes++
	c.mu.Unlock()
	return fn()
}

func (c *crashingStorage) isCrashed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.crashed
}

func (c *crashingStorage) Save(hs *raftpb.HardState, e []*raftpb.Entry) error {
	return c.write(func() error { return c.Storage.Save(hs, e) })
}

func (c *crashingStorage) SetConfState(cs *raftpb.ConfState) error {
	return c.write(func() error { return c.Storage.SetConfState(cs) })
}

func (c *crashingStorage) SetApplied(i uint64) error {
	return c.write(func() error { return c.Storage.SetApplied(i) })
}

func (c *crashingStorage) ApplySnapshot(s *raftpb.Snapshot) error {
	return c.write(func() error { return c.Storage.ApplySnapshot(s) })
}

func (c *crashingStorage) Compact(i uint64) error {
	return c.write(func() error { return c.Storage.Compact(i) })
}

func (c *crashingStorage) CreateSnapshot(i uint64, cs *raftpb.ConfState, data []byte) (*raftpb.Snapshot, error) {
	var s *raftpb.Snapshot
	err := c.write(func() error {
		var err error
		s, err = c.Storage.CreateSnapshot(i, cs, data)
		return err
	})
	return s, err
}

// A node killed at ANY point while persisting its bootstrap must restart.
//
// Bootstrap's first Ready carries the membership entries and the hard state
// that commits them. Written as two commits, a kill between them leaves
// entries with no hard state: StartGroup then reads the directory as fresh
// (empty HardState, no voters), bootstraps again, and raft refuses — "can't
// bootstrap a nonempty Storage" — on every restart from then on. The chaos
// suite hit it in TestLosingQuorumIsSurvivable, which kills two nodes the
// moment they answer /livez, i.e. right on top of that first Ready.
func TestABootstrapInterruptedAtAnyWriteRestarts(t *testing.T) {
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	for limit := 0; limit <= 8; limit++ {
		t.Run(fmt.Sprintf("crash after %d writes", limit), func(t *testing.T) {
			dir := t.TempDir()
			db, st := openGroupStorage(t, dir)
			cs := &crashingStorage{Storage: st, limit: limit}
			g, err := StartGroup(GroupConfig{
				PartitionID: 1,
				Self:        1,
				Peers:       peers,
				Storage:     cs,
				Apply:       (&applyLog{}).apply,
				Transport:   &recordingTransport{},
				TickMS:      10, // the loop drains Ready on a tick
			})
			if err != nil {
				t.Fatal(err)
			}
			// Either the "kill" landed, or the whole bootstrap (three
			// membership entries, committed and applied) reached the disk.
			waitFor(t, "bootstrap persisted or crashed", func() bool {
				return cs.isCrashed() || st.Applied() >= uint64(len(peers))
			})
			g.Stop()
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			db2, st2 := openGroupStorage(t, dir)
			t.Cleanup(func() { _ = db2.Close() })
			g2, err := StartGroup(GroupConfig{
				PartitionID: 1,
				Self:        1,
				Peers:       peers,
				Storage:     st2,
				Apply:       (&applyLog{}).apply,
				Transport:   &recordingTransport{},
				TickMS:      3_600_000,
			})
			if err != nil {
				t.Fatalf("restart after a kill %d writes into the bootstrap: %v", limit, err)
			}
			g2.Stop()
		})
	}
}
