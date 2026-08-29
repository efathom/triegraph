package txn

import "context"

// Router is how a coordinator reaches partitions.
//
// Every method is one replicated step. The interface exists so the
// coordinator's protocol logic can be tested against an in-memory fake:
// standing up three nodes to check that 2PC commits the primary first is a
// slow way to test a decision that has nothing to do with the network.
type Router interface {
	// RouteKey reports which partition holds a key.
	RouteKey(ctx context.Context, key []byte) (uint32, error)

	// Prewrite stages locks and versions on one partition. It returns
	// ErrWriteConflict or ErrKeyLocked without staging anything.
	Prewrite(ctx context.Context, pid uint32, muts []Mutation, primary []byte, startTS, ttlMillis uint64) error

	// Commit turns this transaction's locks into commit records.
	Commit(ctx context.Context, pid uint32, keys [][]byte, startTS, commitTS uint64) error

	// Rollback aborts this transaction's keys.
	Rollback(ctx context.Context, pid uint32, keys [][]byte, startTS uint64) error

	// Resolve decides an in-doubt key from its primary and applies the
	// outcome. nowMillis is the resolver's clock, used only for TTL expiry.
	Resolve(ctx context.Context, key []byte, l Lock, nowMillis uint64) (Status, error)

	// Get reads a key at readTS, returning ErrLockedAt when in doubt.
	Get(ctx context.Context, key []byte, readTS uint64) ([]byte, bool, error)
}
