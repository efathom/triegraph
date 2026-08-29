//go:build chaos

package chaos

import (
	"context"
	"encoding/binary"
	"fmt"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// StartingBalance is what every account holds before the workload starts.
const StartingBalance = int64(1000)

// AccountIDs returns n vertex ids spread evenly across the whole keyspace.
//
// Evenly, because PD routes by vertex-id RANGE: ids clustered at the bottom
// would all land in partition 1 and every transfer would take the
// single-partition path, which is not the path this harness exists to break.
func AccountIDs(n int) []uint64 {
	if n <= 0 {
		return nil
	}
	step := (^uint64(0)) / uint64(n)
	out := make([]uint64, n)
	for i := 0; i < n; i++ {
		// +1 keeps every id strictly inside its slice rather than exactly
		// on a partition boundary, where a split would move it mid-run.
		out[i] = uint64(i)*step + 1
	}
	return out
}

// AccountKey is the transactional key holding an account's balance.
//
// A vertex stub key, so kv.OwnerVID reports the account's own id and PD
// routes it the way it routes any vertex. txn wraps it in its own tags.
func AccountKey(id uint64) []byte { return kv.VertexStubKey(1, id) }

func encodeBalance(v int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(v))
}

func decodeBalance(b []byte) (int64, error) {
	if len(b) != 8 {
		return 0, fmt.Errorf("chaos: balance is %d bytes, want 8", len(b))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// Seed gives every account its starting balance, one transaction per
// account so a failure part-way is visible rather than all-or-nothing.
func Seed(ctx context.Context, c *txn.Coordinator, accounts int, each int64) error {
	for _, id := range AccountIDs(accounts) {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		tx.Set(AccountKey(id), encodeBalance(each))
		if _, err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("chaos: seed account %d: %w", id, err)
		}
	}
	return nil
}

// Transfer moves amount from one account to another in ONE transaction.
//
// Read both, write both, commit. If the two accounts are in different
// partitions this is the 2PC path, which is the point.
func Transfer(ctx context.Context, c *txn.Coordinator, from, to uint64, amount int64) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	fb, ok, err := tx.Get(ctx, AccountKey(from))
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("chaos: account %d does not exist", from)
	}
	tb, ok, err := tx.Get(ctx, AccountKey(to))
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("chaos: account %d does not exist", to)
	}
	fv, err := decodeBalance(fb)
	if err != nil {
		return err
	}
	tv, err := decodeBalance(tb)
	if err != nil {
		return err
	}
	// Balances may go negative. Refusing would make the workload's
	// behaviour depend on read skew, and conservation — the property under
	// test — does not care about the sign.
	tx.Set(AccountKey(from), encodeBalance(fv-amount))
	tx.Set(AccountKey(to), encodeBalance(tv+amount))
	_, err = tx.Commit(ctx)
	return err
}

// ReadBalances reads every account in ONE transaction, so the totals come
// from a single snapshot.
//
// Reading them one at a time would let a transfer land between two reads and
// produce a total that was never real — the checker would then report a
// violation the system did not commit.
func ReadBalances(ctx context.Context, c *txn.Coordinator, accounts int) (map[uint64]int64, error) {
	tx, err := c.Begin(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[uint64]int64, accounts)
	for _, id := range AccountIDs(accounts) {
		b, ok, err := tx.Get(ctx, AccountKey(id))
		if err != nil {
			return nil, err
		}
		if !ok {
			continue // absent; CheckConservationOf catches the count
		}
		v, err := decodeBalance(b)
		if err != nil {
			return nil, err
		}
		out[id] = v
	}
	return out, nil
}

// CheckConservation reports whether the total is unchanged.
func CheckConservation(bal map[uint64]int64, want int64) error {
	var got int64
	for _, v := range bal {
		got += v
	}
	if got != want {
		return fmt.Errorf("chaos: total is %d, want %d (drift %+d) — "+
			"a transaction applied partially, applied twice, or was lost",
			got, want, got-want)
	}
	return nil
}

// CheckConservationOf also asserts that no account vanished.
//
// A missing account reads as absent, and its balance would simply drop out
// of the sum — so a lost write could leave the total looking correct.
func CheckConservationOf(bal map[uint64]int64, want int64, accounts int) error {
	if len(bal) != accounts {
		return fmt.Errorf("chaos: %d of %d accounts survived — a key vanished",
			len(bal), accounts)
	}
	return CheckConservation(bal, want)
}
