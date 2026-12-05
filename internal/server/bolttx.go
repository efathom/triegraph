package server

import (
	"context"
	"errors"
	"fmt"

	"triegraph/internal/bolt"
	"triegraph/internal/exec"
)

// Bookmark names a commit for a Bolt client: its commit timestamp. Opaque
// to the client, as Neo4j's are; nothing reads one back yet (a new
// transaction's start is minted after every earlier commit already).
func Bookmark(commitTS uint64) string { return fmt.Sprintf("triegraph:%d", commitTS) }

// committer is a transaction as the Bolt session needs it: LocalTx and
// ClusterTx.
type committer interface {
	Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
	CommitTS() uint64
}

// boltTx adapts a transaction to bolt.Tx, its commit answered with a
// bookmark.
type boltTx struct{ tx committer }

func (b boltTx) Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error) {
	return b.tx.Run(ctx, query, params)
}

func (b boltTx) Commit(ctx context.Context) (string, error) {
	if err := b.tx.Commit(ctx); err != nil {
		return "", err
	}
	return Bookmark(b.tx.CommitTS()), nil
}

func (b boltTx) Rollback(ctx context.Context) error { return b.tx.Rollback(ctx) }

// Begin opens a Bolt session's transaction on this node.
func (n *Node) Begin(ctx context.Context, readOnly bool) (bolt.Tx, error) {
	t, err := n.beginTx(ctx, readOnly)
	if err != nil {
		return nil, err
	}
	return boltTx{t}, nil
}

// Begin opens a Bolt session's transaction across the cluster.
//
// A store that takes no Cypher writes (cluster.Node.WritesSupported: an
// unmanaged one) has no timestamps either, so no snapshot to hold a
// transaction to: there each statement reads at latest, as a query
// outside a transaction always has, and a write statement is refused.
func (d *Distributed) Begin(ctx context.Context, readOnly bool) (bolt.Tx, error) {
	if unsupported := d.cn.WritesSupported(); unsupported != nil {
		return &latestTx{d: d, readOnly: readOnly, unsupported: unsupported}, nil
	}
	t, err := d.beginTx(ctx, readOnly)
	if err != nil {
		return nil, err
	}
	return boltTx{t}, nil
}

// latestTx is a Bolt transaction on an unmanaged cluster store: reads only,
// each statement at latest (Distributed.Run), with nothing to commit.
type latestTx struct {
	d        *Distributed
	readOnly bool
	// unsupported is why a write statement is refused: WritesSupported's.
	unsupported error
	results     []bolt.Result
}

func (t *latestTx) Run(ctx context.Context, query string, params map[string]any) (bolt.Result, error) {
	res, err := t.d.Run(ctx, query, params)
	if err != nil {
		if !t.readOnly && errors.Is(err, exec.ErrReadOnly) {
			// Not the client's access mode: the store's.
			return nil, fmt.Errorf("%w (%w)", t.unsupported, err)
		}
		return nil, err
	}
	t.results = append(t.results, res)
	return res, nil
}

func (t *latestTx) Commit(context.Context) (string, error) {
	t.close()
	return Bookmark(0), nil
}

func (t *latestTx) Rollback(context.Context) error {
	t.close()
	return nil
}

func (t *latestTx) close() {
	for _, r := range t.results {
		r.Close()
	}
	t.results = nil
}
