//go:build chaos

package chaos

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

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

// PadKey is the transactional key holding an account's padding: rows seeded
// beside the balance, and never read or written again, so that the bank's
// partitions are large enough to need a partition copy that a fault can
// interrupt. A property of the account's own vertex, so it lives in the
// account's partition and moves with it on a split.
func PadKey(id uint64) []byte { return kv.VertexPropKey(1, id, 1) }

// pad is an account's padding: seedPadBytes of bytes that do not compress,
// the same for every seed of the account.
func pad(id uint64) []byte {
	b := make([]byte, seedPadBytes)
	r := rand.New(rand.NewPCG(id, 0x7061640a))
	for i := 0; i+8 <= len(b); i += 8 {
		binary.LittleEndian.PutUint64(b[i:], r.Uint64())
	}
	return b
}

func encodeBalance(v int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(v))
}

func decodeBalance(b []byte) (int64, error) {
	if len(b) != 8 {
		return 0, fmt.Errorf("chaos: balance is %d bytes, want 8", len(b))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// Seed gives every account its starting balance and its padding, one
// transaction per account so a failure part-way is visible rather than
// all-or-nothing.
func Seed(ctx context.Context, c *txn.Coordinator, accounts int, each int64) error {
	for _, id := range AccountIDs(accounts) {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		tx.Set(AccountKey(id), encodeBalance(each))
		tx.Set(PadKey(id), pad(id))
		if _, err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("chaos: seed account %d: %w", id, err)
		}
	}
	return nil
}

// fillRowBytes is the value of each row Fill writes: under the data
// store's 1 KiB value-log threshold, so the rows live in the LSM tables,
// which is all kv.PartitionSize -- and so PD's view of a store's data --
// counts. The bank's padding does not: it is in the value log.
const fillRowBytes = 900

// fillSlices is how many equal slices of the keyspace Fill spreads its rows
// over, each written in its own transactions: a multiple of the partition
// counts the harness bootstraps, so each partition gets an equal share and
// almost every transaction touches one partition.
const fillSlices = 64

// FillKey is the transactional key of one of Fill's rows: a property of a
// vertex no account uses (accounts sit at the start of a slice of the
// keyspace, these two ids on).
func FillKey(vid uint64) []byte { return kv.VertexPropKey(1, vid, 2) }

// Fill writes about total bytes of rows that are never read, spread evenly
// across the keyspace, so a cluster holds data PD can measure and move.
// Each batch is retried until it commits or ctx ends; the rows are the same
// on every attempt, so a retry is an overwrite.
func Fill(ctx context.Context, c *txn.Coordinator, total int) error {
	const perTxn = 32
	rows := (total + fillRowBytes - 1) / fillRowBytes
	perSlice := (rows + fillSlices - 1) / fillSlices
	step := (^uint64(0)) / fillSlices
	for j := range uint64(fillSlices) {
		for k := 0; k < perSlice; k += perTxn {
			for {
				err := fillBatch(ctx, c, j*step+2+uint64(k), min(perTxn, perSlice-k))
				if err == nil {
					break
				}
				select {
				case <-ctx.Done():
					return fmt.Errorf("chaos: fill slice %d: %w", j, err)
				case <-time.After(200 * time.Millisecond):
				}
			}
		}
	}
	return nil
}

func fillBatch(ctx context.Context, c *txn.Coordinator, from uint64, n int) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	for vid := from; vid < from+uint64(n); vid++ {
		v := make([]byte, fillRowBytes)
		r := rand.New(rand.NewPCG(vid, 0x66696c6c))
		for i := 0; i+8 <= len(v); i += 8 {
			binary.LittleEndian.PutUint64(v[i:], r.Uint64())
		}
		tx.Set(FillKey(vid), v)
	}
	_, err = tx.Commit(ctx)
	return err
}

// Transfer moves amount from one account to another in ONE transaction and
// reports what the operation log should record.
//
// Read both, write both, commit. If the two accounts are in different
// partitions this is the 2PC path, which is the point.
//
// The status is the reason this returns more than an error. An error from
// Commit does NOT mean the transaction did not commit: the primary's commit
// entry can replicate and apply while the coordinator's wait for it dies
// with a killed node, a severed link or a deadline. Recording that as
// ABORTED tells the checker a transfer never happened when the database has
// it, and the replay then disagrees with the ledger by the amount of every
// such transfer — noise that looks exactly like a lost write and buries the
// real one. Under a nemesis this is the COMMON case, not a corner.
//
// Only errors that prove nothing was committed are aborts. Everything else
// at commit time is UNKNOWN, which the log already treats as a real answer.
func Transfer(ctx context.Context, c *txn.Coordinator, from, to uint64, amount int64) (string, uint64, error) {
	return TransferObserved(ctx, c, from, to, amount, nil)
}

// TransferObserved is Transfer with an optional observer for the balances it
// read. The chaos worker uses it to log the base values a committed transfer
// was computed from — the evidence that turns a lost update from a drifted
// total into a named stale read — and the snapshot the read was taken at, so
// the analyzer can say whether the read missed a commit BELOW its snapshot
// (a stale read) or missed a conflict ABOVE it (a lost update from a write
// the prewrite check could not see).
func TransferObserved(ctx context.Context, c *txn.Coordinator, from, to uint64, amount int64,
	observe func(fromWas, toWas int64, startTS uint64)) (string, uint64, error) {
	tx, err := c.Begin(ctx)
	if err != nil {
		// Nothing was staged, so nothing can have committed.
		return StatusAborted, 0, err
	}
	fb, ok, err := tx.Get(ctx, AccountKey(from))
	if err != nil {
		return StatusAborted, 0, err
	}
	if !ok {
		return StatusAborted, 0, fmt.Errorf("chaos: account %d does not exist", from)
	}
	tb, ok, err := tx.Get(ctx, AccountKey(to))
	if err != nil {
		return StatusAborted, 0, err
	}
	if !ok {
		return StatusAborted, 0, fmt.Errorf("chaos: account %d does not exist", to)
	}
	fv, err := decodeBalance(fb)
	if err != nil {
		return StatusAborted, 0, err
	}
	tv, err := decodeBalance(tb)
	if err != nil {
		return StatusAborted, 0, err
	}
	// Balances may go negative. Refusing would make the workload's
	// behaviour depend on read skew, and conservation — the property under
	// test — does not care about the sign.
	tx.Set(AccountKey(from), encodeBalance(fv-amount))
	tx.Set(AccountKey(to), encodeBalance(tv+amount))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		return commitStatus(err), 0, err
	}
	// Only a COMMITTED transfer's bases are evidence. An aborted one moved
	// nothing, so what it read is beside the point.
	if observe != nil {
		observe(fv, tv, tx.StartTS())
	}
	return StatusCommitted, commitTS, nil
}

// commitStatus decides whether a failed commit is a definite abort or a
// genuine unknown.
//
// The three sentinels below are refusals by the state machine, reached
// before anything of this transaction could be made visible: a write
// conflict and a blocking lock are both raised by prewrite, and a rolled-back
// transaction has a rollback record that no later commit can override. Each
// means the transaction certainly did not commit.
//
// Anything else — a deadline, a dropped raft proposal, a transport error, a
// killed node — leaves the outcome genuinely unknown, because the entry may
// have applied with nobody left to hear the answer.
func commitStatus(err error) string {
	switch {
	case errors.Is(err, txn.ErrWriteConflict),
		errors.Is(err, txn.ErrKeyLocked),
		errors.Is(err, txn.ErrAlreadyRolledBack):
		return StatusAborted
	default:
		return StatusUnknown
	}
}

// ReadBalances reads every account in ONE transaction, so the totals come
// from a single snapshot.
//
// Reading them one at a time would let a transfer land between two reads and
// produce a total that was never real — the checker would then report a
// violation the system did not commit.
// It also returns the read timestamp, which is what makes the balances
// comparable to the operation log: a transfer committed ABOVE it is simply
// not in this snapshot, and counting it would report a loss that never
// happened.
func ReadBalances(ctx context.Context, c *txn.Coordinator, accounts int) (map[uint64]int64, uint64, error) {
	tx, err := c.Begin(ctx)
	if err != nil {
		return nil, 0, err
	}
	out := make(map[uint64]int64, accounts)
	for _, id := range AccountIDs(accounts) {
		b, ok, err := tx.Get(ctx, AccountKey(id))
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			continue // absent; CheckConservationOf catches the count
		}
		v, err := decodeBalance(b)
		if err != nil {
			return nil, 0, err
		}
		out[id] = v
	}
	return out, tx.StartTS(), nil
}

// Snapshot is what a worker writes on the way out: the ledger, and the
// timestamp it was read at.
type Snapshot struct {
	ReadTS   uint64           `json:"read_ts"`
	Balances map[uint64]int64 `json:"balances"`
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
