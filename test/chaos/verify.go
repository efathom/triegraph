//go:build chaos

package chaos

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/testkit"
	"triegraph/internal/txn"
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

// openStore opens a stopped node's data directory in the mode its marker
// records: the Cypher bank's stores are managed, the Percolator bank's are
// not, and Badger must be told which.
func openStore(dir string) (*kv.Store, error) {
	_, managed, err := kv.StoredMode(dir)
	if err != nil {
		return nil, err
	}
	return kv.Open(kv.Options{Dir: dir, Managed: managed})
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
	// 8 bytes before the partition recorded its newest store timestamp,
	// 16 (index || timestamp) since; the index is the first 8 either way.
	if len(v) != 8 && len(v) != 16 {
		return 0, fmt.Errorf("chaos: applied-index row is %d bytes, want 8 or 16", len(v))
	}
	return binary.BigEndian.Uint64(v[:8]), nil
}

// StoreDigest opens a node's data directory and summarises one partition.
//
// Opening it at all is half the test: a store that cannot be reopened after
// a SIGKILL is itself the failure this harness exists to find.
func StoreDigest(dir string, pid uint32) (Digest, error) {
	s, err := openStore(dir)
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

// StoreDigests summarises EVERY partition a node's store holds, found by
// their range records. A run with the nemesis splitting and merging ends
// with partitions the test did not configure, and one it did configure
// possibly gone; digesting a fixed id would compare the wrong thing or
// nothing.
func StoreDigests(dir string) (map[uint32]Digest, error) {
	s, err := openStore(dir)
	if err != nil {
		return nil, fmt.Errorf("chaos: reopen %s: %w", dir, err)
	}
	var pids []uint32
	err = s.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(nil, func(k, _ []byte) error {
			if len(k) == kv.HdrLen && kv.Tag(k[kv.PIDLen]) == kv.TagPartitionRange {
				pids = append(pids, kv.PartitionOf(k))
			}
			return nil
		})
	})
	_ = s.Close()
	if err != nil {
		return nil, err
	}
	out := map[uint32]Digest{}
	for _, pid := range pids {
		d, err := StoreDigest(dir, pid)
		if err != nil {
			return nil, err
		}
		out[pid] = d
	}
	return out, nil
}

// CompareReplicasByPartition runs CompareReplicas for every partition any
// replica holds, over the replicas that hold it. A partition only one
// replica holds -- a merge's donor that a lagging replica has not dropped
// yet -- is reported, not compared.
func CompareReplicasByPartition(all map[uint64]map[uint32]Digest) error {
	byPID := map[uint32]map[uint64]Digest{}
	for node, ds := range all {
		for pid, d := range ds {
			if byPID[pid] == nil {
				byPID[pid] = map[uint64]Digest{}
			}
			byPID[pid][node] = d
		}
	}
	pids := make([]uint32, 0, len(byPID))
	for pid := range byPID {
		pids = append(pids, pid)
	}
	sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
	var errs []error
	for _, pid := range pids {
		if err := CompareReplicas(byPID[pid]); err != nil {
			errs = append(errs, fmt.Errorf("partition %d: %w", pid, err))
		}
	}
	return errors.Join(errs...)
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

// VersionState is one write record and the version it points at.
type VersionState struct {
	CommitTS uint64
	StartTS  uint64
	Kind     txn.Kind
	// HasData is whether the version this record PROMISES still exists. A
	// commit record without one is not a stale read, it is a destroyed
	// write, and the two need telling apart.
	HasData bool
	Value   int64
}

// KeyState is everything one replica holds for one transactional key.
//
// The digest answers "do the replicas agree". This answers "agree about
// WHAT", which is the question a conservation violation actually raises: an
// account reading its seed value could be a transfer that never committed, a
// transfer rolled back after it committed, or a commit record whose version
// was deleted underneath it. Those are three different bugs and the total
// alone cannot tell them apart.
//
// It exists because the evidence is otherwise gone. A nemesis run costs
// three minutes, fails perhaps one time in six, and deletes its stores with
// the temp directory when it ends.
type KeyState struct {
	Locked   bool
	Lock     txn.Lock
	Versions []VersionState
}

func (k KeyState) String() string {
	var b strings.Builder
	if k.Locked {
		fmt.Fprintf(&b, "LOCKED by txn %d (primary %x, ttl %dms)",
			k.Lock.StartTS, k.Lock.Primary, k.Lock.TTLMillis)
	} else {
		b.WriteString("unlocked")
	}
	if len(k.Versions) == 0 {
		b.WriteString("; no write records")
		return b.String()
	}
	b.WriteString("; newest first:")
	for _, v := range k.Versions {
		fmt.Fprintf(&b, "\n      commit_ts %d start_ts %d %s", v.CommitTS, v.StartTS, v.Kind)
		switch {
		case v.Kind == txn.KindRollback:
			b.WriteString(" (a hole: reads walk past it)")
		case v.Kind == txn.KindDelete:
			// A delete has no data key by definition. Reporting it as a
			// destroyed version cried wolf on correct state.
			b.WriteString(" (a committed delete: no version is expected)")
		case !v.HasData:
			b.WriteString("  <-- COMMITTED BUT ITS VERSION IS GONE")
		default:
			fmt.Fprintf(&b, " = %d", v.Value)
		}
	}
	return b.String()
}

// Visibility is what the version chain says about one read timestamp.
type Visibility int

const (
	// VisibleUnknown: the answer lies further back than the versions
	// dumped, so the chain does not say.
	VisibleUnknown Visibility = iota
	// VisibleValue: a committed version was found and its data is present.
	VisibleValue
	// VisibleDeleted: the newest committed record is a delete, so the key
	// legitimately has no value at this timestamp.
	VisibleDeleted
	// VisibleDestroyed: a commit record was found and the version it names
	// is GONE. This is corruption, and it is the single most valuable thing
	// this dump can find.
	VisibleDestroyed
)

// VisibleAt reports the value a snapshot read at readTS should have
// returned: the newest commit record at or below it, walking past rollback
// records the way a reader does.
//
// Three outcomes, not two. The previous version returned (value, HasData),
// which folded "the chain does not reach back this far" together with "the
// chain reaches it and the version has been destroyed" into one false — and
// the caller's not-found branch then skipped the read-versus-store
// comparison in exactly the case the comparison exists for. A committed
// KindDelete hit the same path: it has no data key by definition, so it both
// printed the corruption warning and reported that the chain was silent.
func (k KeyState) VisibleAt(readTS uint64) (int64, Visibility) {
	for _, v := range k.Versions {
		if v.CommitTS > readTS {
			continue
		}
		if v.Kind == txn.KindRollback {
			continue // a hole, not an answer
		}
		switch {
		case v.Kind == txn.KindDelete:
			// No data key is CORRECT here; the delete is the answer.
			return 0, VisibleDeleted
		case !v.HasData:
			return 0, VisibleDestroyed
		default:
			return v.Value, VisibleValue
		}
	}
	return 0, VisibleUnknown
}

// DumpKey reads one key's raw transactional state from a stopped node.
//
// Stopped, necessarily: a running node holds the Badger directory lock, so
// this can only be called after the cluster is down — which is also when the
// replica digests are taken.
func DumpKey(dir string, pid uint32, key []byte, max int) (KeyState, error) {
	s, err := openStore(dir)
	if err != nil {
		return KeyState{}, fmt.Errorf("chaos: reopen %s: %w", dir, err)
	}
	defer func() { _ = s.Close() }()

	var st KeyState
	err = s.ViewAt(0, func(x *kv.Txn) error {
		l, locked, err := txn.ReadLock(x, pid, key)
		if err != nil {
			return err
		}
		st.Locked, st.Lock = locked, l

		prefix := kv.WritePrefix(pid, key)
		serr := x.ScanFrom(prefix, kv.WriteSeek(pid, key, ^uint64(0)), func(k, v []byte) error {
			if len(st.Versions) >= max {
				return kv.ErrStopScan
			}
			_, cts, ok := kv.ParseVersionedKey(k)
			if !ok {
				return nil
			}
			rec, derr := txn.DecodeWriteRecord(v)
			if derr != nil {
				return derr
			}
			vs := VersionState{CommitTS: cts, StartTS: rec.StartTS, Kind: rec.Kind}
			if b, gerr := x.Get(kv.DataKey(pid, key, rec.StartTS)); gerr == nil {
				vs.HasData = true
				if len(b) == 8 {
					vs.Value = int64(binary.BigEndian.Uint64(b))
				}
			}
			st.Versions = append(st.Versions, vs)
			return nil
		})
		if serr != nil && !errors.Is(serr, kv.ErrStopScan) {
			return serr
		}
		return nil
	})
	return st, err
}

// DiffReplicas lists how two replicas' copies of partition pid differ: each
// key one holds and the other does not, or holds at a different value, with
// every version each holds of it (a managed store's history, tombstones
// included). At most max keys are listed.
//
// The digest says only that two replicas differ, and the stores are deleted
// when the run ends; the key that differs, and its history on each side, is
// what says which code wrote it.
func DiffReplicas(dirA, dirB string, pid uint32, max int) ([]string, error) {
	a, err := partitionVersions(dirA, pid)
	if err != nil {
		return nil, err
	}
	b, err := partitionVersions(dirB, pid)
	if err != nil {
		return nil, err
	}
	keys := map[string]bool{}
	for k := range a {
		keys[k] = true
	}
	for k := range b {
		keys[k] = true
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	// Keys whose current value differs come first: they are the divergence.
	// Keys that differ only in older versions follow, and are often only
	// each store's own garbage collection having reached further.
	current := func(vs []string) string {
		if len(vs) == 0 || strings.HasSuffix(vs[0], "=DEL") {
			return ""
		}
		_, v, _ := strings.Cut(vs[0], "=")
		return v
	}
	sort.SliceStable(sorted, func(i, j int) bool {
		di := current(a[sorted[i]]) != current(b[sorted[i]])
		dj := current(a[sorted[j]]) != current(b[sorted[j]])
		return di && !dj
	})
	var out []string
	for _, k := range sorted {
		va, vb := a[k], b[k]
		if slices.Equal(va, vb) {
			continue
		}
		if len(out) == max {
			out = append(out, "... more keys differ")
			break
		}
		out = append(out, fmt.Sprintf("key %x (tag %d)\n      A: %s\n      B: %s",
			k, []byte(k)[min(kv.PIDLen, len(k)-1)], strings.Join(va, " "), strings.Join(vb, " ")))
	}
	return out, nil
}

// partitionVersions reads every version of every key of pid but the apply
// state, as "v<version>=<value>" or "v<version>=DEL", newest first.
func partitionVersions(dir string, pid uint32) (map[string][]string, error) {
	s, err := openStore(dir)
	if err != nil {
		return nil, fmt.Errorf("chaos: reopen %s: %w", dir, err)
	}
	defer func() { _ = s.Close() }()
	out := map[string][]string{}
	err = s.ScanVersions(kv.PartitionPrefix(pid), func(op kv.Op) error {
		if isApplyState(op.Key) {
			return nil
		}
		v := fmt.Sprintf("v%d=%x", op.Version, op.Val)
		if op.Delete {
			v = fmt.Sprintf("v%d=DEL", op.Version)
		}
		out[string(op.Key)] = append(out[string(op.Key)], v)
		return nil
	})
	return out, err
}

// ExplainDivergence logs, for every partition where replicas at the same
// applied index differ, how the first two of them differ key by key.
func ExplainDivergence(t interface{ Logf(string, ...any) }, dirs map[uint64]string, all map[uint64]map[uint32]Digest) {
	byPID := map[uint32]map[uint64][]uint64{} // pid -> applied -> nodes
	for node, ds := range all {
		for pid, d := range ds {
			if byPID[pid] == nil {
				byPID[pid] = map[uint64][]uint64{}
			}
			byPID[pid][d.Applied] = append(byPID[pid][d.Applied], node)
		}
	}
	for pid, byIdx := range byPID {
		for idx, nodes := range byIdx {
			sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
			for _, n := range nodes[1:] {
				if all[n][pid].Sum == all[nodes[0]][pid].Sum {
					continue
				}
				lines, err := DiffReplicas(dirs[nodes[0]], dirs[n], pid, 20)
				if err != nil {
					t.Logf("partition %d: diff node %d against node %d: %v", pid, nodes[0], n, err)
					continue
				}
				t.Logf("partition %d at applied %d: node %d (A) against node %d (B):\n    %s",
					pid, idx, nodes[0], n, strings.Join(lines, "\n    "))
			}
		}
	}
}

// dataDirs is every member's data directory: a node Replace stopped for
// good has none left, and the node that joined in its place is a member.
func dataDirs(s *Supervisor) map[uint64]string {
	out := map[uint64]string{}
	for _, id := range s.Members() {
		out[id] = s.DataDir(id)
	}
	return out
}

// repairedOnto reports whether PD's directory has every partition voted in
// by joined and held by old in no form: what the replace fault leaves once
// PD has rebuilt the lost node's replicas on the new one. It says why not
// when it is not.
func repairedOnto(d *pd.Directory, old, joined uint64) (bool, string) {
	pids := make([]uint32, 0, len(d.Partitions))
	for pid := range d.Partitions {
		pids = append(pids, pid)
	}
	sortPIDs(pids)
	for _, pid := range pids {
		p := d.Partitions[pid]
		switch {
		case !p.HasVoter(joined):
			return false, fmt.Sprintf("partition %d: voters %v, learners %v, without node %d", pid, p.Voters, p.Learners, joined)
		case p.HasVoter(old) || slices.Contains(p.Learners, old):
			return false, fmt.Sprintf("partition %d: voters %v, learners %v, still with node %d", pid, p.Voters, p.Learners, old)
		case len(p.Learners) > 0:
			return false, fmt.Sprintf("partition %d: learners %v left", pid, p.Learners)
		}
	}
	return len(pids) > 0, "no partitions"
}

// requireReplaced checks the replace fault's outcome: within d, PD has
// rebuilt every partition on the node that joined and dropped the lost
// one, and the new node was filled by partition copies.
func requireReplaced(t *testing.T, s *Supervisor, pdc *pd.Client, old, joined uint64, d time.Duration) {
	t.Helper()
	why := "PD never answered"
	ok := testkit.Within(d, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		dir, err := pdc.RefreshDirectory(ctx)
		cancel()
		if err != nil {
			why = err.Error()
		} else if done, w := repairedOnto(dir, old, joined); done {
			return true
		} else {
			why = w
		}
		time.Sleep(500 * time.Millisecond)
		return false
	})
	if !ok {
		t.Errorf("node %d replaced node %d, and PD did not repair onto it in %v: %s", joined, old, d, why)
		s.DumpLogs(t, 40)
		return
	}
	// Its traffic goes through the proxy's pair links, both ways, so a
	// partition fault cuts it as it cuts any other node's. Raft talks
	// leader to follower, so not every pair need have talked; some must
	// have, each way.
	in, out := 0, 0
	for _, m := range s.Members() {
		if m != joined {
			in += s.proxy.Used(m, joined)
			out += s.proxy.Used(joined, m)
		}
	}
	t.Logf("replace: node %d's proxy links forwarded %d connections to it and %d from it", joined, in, out)
	if in == 0 || out == 0 {
		t.Errorf("node %d's traffic did not go through its proxy links both ways (%d in, %d out)", joined, in, out)
	}
	n := s.CopiesSentTo(joined)
	t.Logf("replace: node %d holds every partition in node %d's place; %d partition copies sent to it", joined, old, n)
	if n == 0 {
		t.Errorf("node %d votes in every partition but was sent no partition copy", joined)
	}
}

// CopiesSentTo counts the partition copies delivered whole to node id,
// from every node's log.
func (s *Supervisor) CopiesSentTo(id uint64) int {
	re := regexp.MustCompile(fmt.Sprintf(`rpc: copy \S+ sent to node %d\b`, id))
	n := 0
	for _, from := range s.AllIDs() {
		if b, err := os.ReadFile(s.logPath(from)); err == nil {
			n += len(re.FindAll(b, -1))
		}
	}
	return n
}
