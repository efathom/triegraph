package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"triegraph/internal/bolt"
	"triegraph/internal/exec"
)

func runIn(t *testing.T, tx bolt.Tx, q string) error {
	t.Helper()
	res, err := tx.Run(context.Background(), q, nil)
	if err != nil {
		return err
	}
	for res.Next() {
	}
	return res.Err()
}

// A Bolt transaction on a single node commits with a bookmark naming its
// commit, and a read-only one refuses a write by its access mode.
func TestNodeBoltTransactions(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		ctx := context.Background()
		tx, err := n.Begin(ctx, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := runIn(t, tx, "CREATE (:A {v: 1})"); err != nil {
			t.Fatal(err)
		}
		bm, err := tx.Commit(ctx)
		if err != nil || !strings.HasPrefix(bm, "triegraph:") {
			t.Fatalf("commit = %q, %v; want a bookmark", bm, err)
		}

		ro, err := n.Begin(ctx, true)
		if err != nil {
			t.Fatal(err)
		}
		if err := runIn(t, ro, "MATCH (a:A) RETURN a.v"); err != nil {
			t.Fatalf("a read in a read-only transaction: %v", err)
		}
		if err := runIn(t, ro, "CREATE (:B)"); !errors.Is(err, exec.ErrReadOnly) {
			t.Errorf("a write in a read-only transaction = %v, want ErrReadOnly", err)
		}
		_ = ro.Rollback(ctx)
		if id, ok := n.cat.LabelID("B"); ok {
			t.Errorf("the refused write registered label B (%d)", id)
		}
	})
}
