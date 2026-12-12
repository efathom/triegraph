//go:build boltgate

package bolttest

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"

	"triegraph/internal/txn"
	"triegraph/test/chaos"
)

// SPEC 2 (kill): a cross-partition transaction whose coordinator is
// SIGKILLed in the middle of COMMIT ends all or nothing once readers have
// resolved it — absent if the coordinator died before the primary
// committed, present if after.
//
// Real processes, so the kill destroys the coordinator's memory and its
// sockets the way a crash does. The coordinator is a daemon built with the
// crashpoints tag: armed, it stops at the named commit stage and says so,
// and the harness SIGKILLs it there.
//
// Placement: partition 1 on nodes 1 and 2, partition 2 on nodes 2 and 3
// (PD keeps two voters each). Node 3 hosts only partition 2, so its CREATEs
// land there; the hub it links them to was created through node 1, in
// partition 1, which also holds the primary (the smallest key). Killing
// node 3 leaves partition 1 whole; partition 2 waits for node 3 to come
// back, as a two-voter group must.
func TestACoordinatorKilledMidCommitEndsAllOrNothing(t *testing.T) {
	for _, tc := range []struct {
		stage string
		want  int64 // spokes, and hub in-edges, after resolution
	}{
		{txn.StageBeforePrimary, 0},
		{txn.StageAfterPrimary, 2},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			killMidCommit(t, tc.stage, tc.want)
		})
	}
}

func killMidCommit(t *testing.T, stage string, want int64) {
	const coordinator = 3
	marks := t.TempDir()
	arm := filepath.Join(marks, "arm")
	reached := filepath.Join(marks, "reached")
	d := chaos.StartDaemons(t, chaos.DaemonOptions{
		Nodes: 3, Parts: 2, Replicas: 2,
		Placement: map[uint32][]uint64{1: {1, 2}, 2: {2, 3}},
		Tags:      []string{"crashpoints"},
		Env: func(id uint64) []string {
			if id != coordinator {
				return nil
			}
			return []string{
				"TRIEGRAPH_CRASHPOINT=" + stage,
				"TRIEGRAPH_CRASHPOINT_ARM=" + arm,
				"TRIEGRAPH_CRASHPOINT_REACHED=" + reached,
			}
		},
	})
	d.WaitServing(t, 2*time.Minute)
	drivers := map[uint64]neo4j.DriverWithContext{}
	for _, id := range d.AllIDs() {
		drivers[id] = newDriver(t, tcpAddr(t, d.BoltAddr(id)))
	}
	write := func(id uint64, q string) {
		t.Helper()
		s := drivers[id].NewSession(context.Background(), neo4j.SessionConfig{})
		defer func() { _ = s.Close(context.Background()) }()
		if _, err := s.ExecuteWrite(gateCtx(t), func(tx neo4j.ManagedTransaction) (any, error) {
			return collect(gateCtx(t), tx, q, nil)
		}); err != nil {
			d.DumpLogs(t, 30)
			t.Fatalf("node %d: %s: %v", id, q, err)
		}
	}
	count := func(id uint64, q string) int64 {
		t.Helper()
		s := drivers[id].NewSession(context.Background(), neo4j.SessionConfig{})
		defer func() { _ = s.Close(context.Background()) }()
		rows, err := s.ExecuteRead(gateCtx(t), func(tx neo4j.ManagedTransaction) (any, error) {
			return collect(gateCtx(t), tx, q, nil)
		})
		if err != nil {
			d.DumpLogs(t, 30)
			t.Fatalf("node %d: %s: %v", id, q, err)
		}
		r := rows.([][]any)
		if len(r) != 1 || len(r[0]) != 1 {
			t.Fatalf("node %d: %s returned %v", id, q, r)
		}
		n, _ := r[0][0].(int64)
		return n
	}

	write(1, "CREATE (:Hub {name: 'hub'})") // partition 1
	// The names the transaction uses exist before it, so the killed commit
	// is the transaction's rows and nothing else.
	write(coordinator, "CREATE (s:Spoke {i: -1})-[:TO]->(:Spoke {i: -2})")
	write(coordinator, "MATCH (s:Spoke) DETACH DELETE s")

	if err := os.WriteFile(arm, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	committed := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		s := drivers[coordinator].NewSession(ctx, neo4j.SessionConfig{})
		defer func() { _ = s.Close(context.Background()) }()
		tx, err := s.BeginTransaction(ctx)
		if err != nil {
			committed <- fmt.Errorf("begin: %w", err)
			return
		}
		rows, err := collect(ctx, tx, "MATCH (h:Hub {name: 'hub'}) "+
			"CREATE (:Spoke {i: 0})-[:TO]->(h), (:Spoke {i: 1})-[:TO]->(h) RETURN count(*)", nil)
		if err != nil {
			committed <- fmt.Errorf("run: %w", err)
			return
		}
		if fmt.Sprint(rows) != "[[1]]" {
			committed <- fmt.Errorf("the CREATE matched %v hubs, want [[1]]", rows)
			return
		}
		committed <- tx.Commit(ctx)
	}()

	deadline := time.Now().Add(time.Minute)
	for {
		if _, err := os.Stat(reached); err == nil {
			break
		}
		select {
		case err := <-committed:
			d.DumpLogs(t, 30)
			t.Fatalf("the transaction finished (%v) without reaching crashpoint %s", err, stage)
		default:
		}
		if time.Now().After(deadline) {
			d.DumpLogs(t, 30)
			t.Fatalf("crashpoint %s never reached", stage)
		}
		time.Sleep(50 * time.Millisecond)
	}
	d.Kill(coordinator) // SIGKILL, mid-commit
	select {
	case err := <-committed:
		if err == nil {
			t.Fatal("COMMIT reported success from a coordinator killed before it answered")
		}
		t.Logf("the client's COMMIT: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("the client's COMMIT never returned after its coordinator died")
	}

	// Back up, disarmed: partition 2's second voter.
	if err := os.Remove(arm); err != nil {
		t.Fatal(err)
	}
	d.Restart(t, coordinator)
	d.WaitServing(t, 2*time.Minute)

	// Every node, every side of the transaction: the spokes (partition
	// 2's rows), the hub's in-edges (partition 1's), and the pattern
	// joining them agree, and agree with the stage.
	for _, id := range d.AllIDs() {
		spokes := count(id, "MATCH (s:Spoke) RETURN count(s)")
		in := count(id, "MATCH (:Hub {name: 'hub'})<-[r:TO]-() RETURN count(r)")
		joined := count(id, "MATCH (:Spoke)-[r:TO]->(:Hub) RETURN count(r)")
		if spokes != want || in != want || joined != want {
			t.Errorf("node %d after the kill at %s: %d spokes, %d hub in-edges, %d joined; want %d of each",
				id, stage, spokes, in, joined, want)
		}
	}
}

func tcpAddr(t *testing.T, s string) net.Addr {
	t.Helper()
	a, err := net.ResolveTCPAddr("tcp", s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}
