package server

import (
	"context"
	"testing"
)

// A single managed node reclaims old versions: the discard point follows
// its commits, and stops at the oldest open transaction or query.
func TestASingleNodesDiscardFollowsItsCommits(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	ctx := context.Background()
	begin := func() *LocalTx {
		t.Helper()
		tx, err := n.BeginTx(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}
	write := func() uint64 {
		t.Helper()
		tx := begin()
		if _, err := tx.Run(ctx, "CREATE (:A {x: 1})", nil); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		return tx.CommitTS()
	}
	discard := n.Store().DiscardBelow

	if ts := write(); discard() != ts {
		t.Fatalf("discard = %d after a commit at %d with nothing open", discard(), ts)
	}
	old := begin()
	write()
	res, err := n.Run(ctx, "MATCH (a:A) RETURN a", nil)
	if err != nil {
		t.Fatal(err)
	}
	queryTS := n.Store().LastCommit()
	write()
	if got := discard(); got > old.StartTS() {
		t.Fatalf("discard = %d, past the open transaction's start %d", got, old.StartTS())
	}
	if err := old.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := discard(); got != queryTS {
		t.Fatalf("discard = %d with a query open since %d", got, queryTS)
	}
	last := write()
	if got := discard(); got != queryTS {
		t.Fatalf("discard = %d with a query open since %d", got, queryTS)
	}
	res.Close()
	if got := discard(); got != last {
		t.Fatalf("discard = %d with nothing open, want the last commit %d", got, last)
	}
	// Rolling back twice does not release twice.
	if err := old.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
