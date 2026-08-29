//go:build chaos

package chaos

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"

	"triegraph/internal/kv"
)

// Digest summarises one replica's copy of one partition.
//
// A hash rather than the rows themselves: a partition can hold millions of
// keys and the comparison only needs to answer "same or not". When it
// answers "not", the run's directories are still on disk for a human to
// diff.
type Digest struct {
	Applied uint64
	Rows    uint64
	Sum     string
}

// appliedIndex reads the Raft index this partition's data reflects.
//
// Absent means nothing has applied yet, which is 0 rather than an error — a
// node killed before its first apply is a legitimate state.
func appliedIndex(x *kv.Txn, pid uint32) (uint64, error) {
	v, err := x.Get(kv.AppliedIndexKey(pid))
	if errors.Is(err, kv.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(v) != 8 {
		return 0, fmt.Errorf("chaos: applied-index row is %d bytes, want 8", len(v))
	}
	return binary.BigEndian.Uint64(v), nil
}

// StoreDigest opens a node's data directory and summarises one partition.
//
// Opening it at all is half the test: a store that cannot be reopened after
// a SIGKILL is itself the failure this harness exists to find.
func StoreDigest(dir string, pid uint32) (Digest, error) {
	s, err := kv.Open(kv.Options{Dir: dir})
	if err != nil {
		return Digest{}, fmt.Errorf("chaos: reopen %s: %w", dir, err)
	}
	defer func() { _ = s.Close() }()

	var d Digest
	h := sha256.New()
	err = s.ViewAt(0, func(x *kv.Txn) error {
		applied, err := appliedIndex(x, pid)
		if err != nil {
			return err
		}
		d.Applied = applied

		prefix := make([]byte, kv.PIDLen)
		binary.BigEndian.PutUint32(prefix, pid)
		return x.ScanPrefix(prefix, func(k, v []byte) error {
			// The apply-state row is per-replica by design — a follower is
			// legitimately behind — so it is summarised separately in
			// Applied rather than hashed in.
			if isApplyState(k) {
				return nil
			}
			d.Rows++
			_, _ = h.Write(k)
			_, _ = h.Write(v)
			return nil
		})
	})
	if err != nil {
		return Digest{}, err
	}
	d.Sum = hex.EncodeToString(h.Sum(nil))
	return d, nil
}

func isApplyState(k []byte) bool {
	return len(k) > kv.PIDLen && kv.Tag(k[kv.PIDLen]) == kv.TagApplyState
}

// CompareReplicas reports divergence among replicas that reached the SAME
// applied index.
//
// Only the same index, because two replicas at different indexes hold
// different bytes and neither is wrong. And at least two must match, or
// nothing was compared and reporting success would be a lie.
func CompareReplicas(digests map[uint64]Digest) error {
	byIndex := map[uint64][]uint64{}
	for node, d := range digests {
		byIndex[d.Applied] = append(byIndex[d.Applied], node)
	}
	var (
		bestIdx   uint64
		bestNodes []uint64
	)
	for idx, nodes := range byIndex {
		if len(nodes) > len(bestNodes) || (len(nodes) == len(bestNodes) && idx > bestIdx) {
			bestIdx, bestNodes = idx, nodes
		}
	}
	if len(bestNodes) < 2 {
		idxs := make([]uint64, 0, len(byIndex))
		for idx := range byIndex {
			idxs = append(idxs, idx)
		}
		sort.Slice(idxs, func(i, j int) bool { return idxs[i] < idxs[j] })
		return fmt.Errorf("chaos: no two replicas reached the same applied index %v — "+
			"nothing was compared, so nothing was verified", idxs)
	}

	sort.Slice(bestNodes, func(i, j int) bool { return bestNodes[i] < bestNodes[j] })
	want := digests[bestNodes[0]]
	for _, node := range bestNodes[1:] {
		got := digests[node]
		if got.Sum != want.Sum || got.Rows != want.Rows {
			return fmt.Errorf(
				"chaos: DIVERGENCE at applied index %d — node %d has %d rows (%s), "+
					"node %d has %d rows (%s)",
				bestIdx, bestNodes[0], want.Rows, want.Sum[:12], node, got.Rows, got.Sum[:12])
		}
	}
	return nil
}
