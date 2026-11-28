package cluster

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// Time on a partition advances only by applying a timestamped command, so
// a partition nobody writes to would hold its newest timestamp still and
// anything waiting on it (the delta stream, snapshot reads) would wait
// forever. An idle leader therefore proposes a CloseCommand.

// countCloses counts applied events that carry no ops: only a close
// notifies with none.
func countCloses(n *Node) *atomic.Int64 {
	var c atomic.Int64
	n.OnApply(func(pid uint32, ts uint64, ops []kv.Op) {
		if len(ops) == 0 {
			c.Add(1)
		}
	})
	return &c
}

func TestAnIdlePartitionsNewestTimestampAdvances(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = true
		c.CloseInterval = 50 * time.Millisecond
	})
	l0 := newestTS(t, n, 1)
	time.Sleep(300 * time.Millisecond)
	if l1 := newestTS(t, n, 1); l1 <= l0 {
		t.Errorf("newest ts %d after 300ms idle, want > %d", l1, l0)
	}
}

func TestABusyPartitionIsNotClosed(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = true
		c.CloseInterval = 100 * time.Millisecond
	})
	closes := countCloses(n)
	deadline := time.Now().Add(300 * time.Millisecond)
	for i := uint64(1); time.Now().Before(deadline); i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := n.Write(ctx, 1, func(x *kv.Txn) error {
			return x.Set(kv.VertexStubKey(1, i), []byte("v"))
		})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := closes.Load(); got != 0 {
		t.Errorf("%d closes applied on a partition taking writes every 10ms, want 0", got)
	}
}

func TestCloseIsOffOnAnUnmanagedStore(t *testing.T) {
	n := newNode(t, func(c *Config) { c.CloseInterval = 50 * time.Millisecond })
	closes := countCloses(n)
	time.Sleep(300 * time.Millisecond)
	if got := closes.Load(); got != 0 {
		t.Errorf("%d closes applied on an unmanaged store, want 0", got)
	}
}

func TestNegativeIntervalDisablesClose(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = true
		c.CloseInterval = -1
	})
	closes := countCloses(n)
	time.Sleep(300 * time.Millisecond)
	if got := closes.Load(); got != 0 {
		t.Errorf("%d closes applied with close disabled, want 0", got)
	}
}

func TestAStaleCloseIsRejectedAndRecordsNothing(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	idx, _ := n.AppliedIndex(1)
	if err := n.applyClose(1, 2, &rpc.CloseCommand{StoreTs: 100}); err == nil {
		t.Fatal("a close at ts 100 over L=100 was accepted")
	}
	if got := newestTS(t, n, 1); got != 100 {
		t.Errorf("L = %d after a stale close, want 100", got)
	}
	if got, _ := n.AppliedIndex(1); got != idx {
		t.Errorf("applied index %d after a stale close, want %d", got, idx)
	}
}
