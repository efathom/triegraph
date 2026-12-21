//go:build chaos

package chaos

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"triegraph/internal/pd"
	"triegraph/internal/testkit"
)

// soakDuration is how long TestRebalanceSettles watches a settled cluster:
// two minutes by default, and CHAOS_SOAK_MINUTES when asked for. The
// design's criterion is ten, run deliberately, as the nemesis's thirty is.
func soakDuration(t *testing.T) time.Duration {
	t.Helper()
	if v := os.Getenv("CHAOS_SOAK_MINUTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("CHAOS_SOAK_MINUTES=%q: %v", v, err)
		}
		return time.Duration(n) * time.Minute
	}
	return 2 * time.Minute
}

// The rebalance cluster: three stores holding rebalanceSoakParts
// partitions of about rebalanceSoakPartBytes each, three voters apiece.
// Each node's memtables are 2 MiB, so the data is in flushed tables, which
// is all PD's size estimate counts; at the 64 MiB default PD would see
// nothing and move nothing.
const (
	rebalanceSoakStores    = 3
	rebalanceSoakParts     = 8
	rebalanceSoakPartBytes = 8 << 20
)

// An empty node added to a loaded cluster is filled by PD's rebalancing
// until every store is within ReplicaImbalance of the mean; then the
// cluster stays still. Over the soak no replica moves, and over the whole
// run no replica goes back to a store it was just moved off.
func TestRebalanceSettles(t *testing.T) {
	soak := soakDuration(t)
	c := startWorkload(t, workloadOptions{
		Nodes: rebalanceSoakStores, Accounts: 16,
		Parts: rebalanceSoakParts, Replicas: 3,
		FillBytes:   rebalanceSoakParts * rebalanceSoakPartBytes,
		NoTransfers: true,
		Env:         []string{"TRIEGRAPH_CHAOS_MEMTABLE_BYTES=" + strconv.Itoa(2<<20)},
	})
	c.WaitReady(t)
	c.WaitSeeded(t, 5*time.Minute)
	pdc := c.PDClient(t)

	// Most of the data is flushed and reported before the new node comes:
	// the loaded stores' scores are what it is balanced against.
	const total = rebalanceSoakParts * rebalanceSoakPartBytes
	var last map[uint64]uint64
	if !testkit.Within(2*time.Minute, func() bool {
		if d := directoryNow(pdc); d != nil {
			last = soakScores(d)
			if last[1] >= total/2 {
				return true
			}
		}
		time.Sleep(time.Second)
		return false
	}) {
		c.DumpLogs(t, 20)
		t.Fatalf("PD never saw store 1 hold half of the %d MiB written; scores %v", total>>20, last)
	}
	t.Logf("scores before the new node: %v", last)

	joined := c.AddNode(t)
	t.Logf("node %d joined with only itself in its config", joined)
	w := watchPlacement(t, pdc)

	// Settled: every store within ReplicaImbalance of the mean, every
	// partition at three voters and no learner, no placeholder anywhere.
	var settled *pd.Directory
	if !testkit.Within(6*time.Minute, func() bool {
		d := directoryNow(pdc)
		if d != nil && balanced(d, c.Members()) {
			settled = d
			return true
		}
		if d != nil {
			last = soakScores(d)
		}
		time.Sleep(time.Second)
		return false
	}) {
		w.stop()
		c.DumpLogs(t, 20)
		c.pd.DumpLogs(t, 20)
		t.Fatalf("the cluster did not settle within %.0f%% of the mean; last scores %v",
			pd.DefaultReplicaImbalance*100, last)
	}
	t.Logf("settled: scores %v", soakScores(settled))

	// The soak: nothing moves. Every membership step a move or a repair
	// takes -- a placeholder, a learner, a vote, a removal -- shows in
	// PD's directory, so a directory that does not change is a cluster
	// to which no replica operator was issued. Leadership may move:
	// balancing leaders is not moving replicas.
	want := placement(settled)
	ticks, unchanged := 0, 0
	deadline := time.Now().Add(soak)
	for time.Now().Before(deadline) {
		time.Sleep(time.Second)
		d := directoryNow(pdc)
		if d == nil {
			continue
		}
		ticks++
		if got := placement(d); got != want {
			w.stop()
			t.Fatalf("after %d still ticks, a replica moved in a settled cluster:\nsettled: %s\nnow:     %s\nscores then %v, now %v",
				unchanged, want, got, soakScores(settled), soakScores(d))
		}
		unchanged++
	}
	t.Logf("soak: %v, %d directory reads, no replica moved", soak, ticks)
	if ticks < int(soak/time.Second)/2 {
		t.Errorf("PD answered only %d of about %d directory reads in the soak; the cluster was not watched",
			ticks, int(soak/time.Second))
	}
	for _, v := range w.stop() {
		t.Error(v)
	}

	// And every partition's voters hold the same rows.
	c.StopAll()
	time.Sleep(2 * time.Second)
	all := map[uint64]map[uint32]Digest{}
	for _, id := range c.Members() {
		ds, err := StoreDigests(c.DataDir(id))
		if err != nil {
			t.Fatalf("node %d's store did not reopen: %v", id, err)
		}
		all[id] = ds
	}
	if err := CompareReplicasByPartition(all); err != nil {
		t.Errorf("%v", err)
		ExplainDivergence(t, dataDirs(c.Supervisor), all)
	}
}

// directoryNow is PD's directory as its leader has it, not a cached copy;
// nil if PD cannot answer.
func directoryNow(pdc *pd.Client) *pd.Directory {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d, err := pdc.RefreshDirectory(ctx)
	if err != nil {
		return nil
	}
	return d
}

// soakScores is each store's score as PD computes it: the leader-reported
// bytes of every partition it votes in.
func soakScores(d *pd.Directory) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, p := range d.Partitions {
		var b uint64
		if st, ok := d.Stores[p.Leader]; ok {
			b = st.PartitionBytes[p.ID]
		}
		for _, v := range p.Voters {
			out[v] += b
		}
	}
	return out
}

// balanced reports whether every store in stores scores within
// DefaultReplicaImbalance of the mean, with no add under way: three voters
// and no learner in every partition, and no placeholder reported.
func balanced(d *pd.Directory, stores []uint64) bool {
	for _, p := range d.Partitions {
		if len(p.Voters) != 3 || len(p.Learners) != 0 {
			return false
		}
	}
	for _, id := range stores {
		if st, ok := d.Stores[id]; !ok || len(st.Placeholders) != 0 {
			return false
		}
	}
	scores := soakScores(d)
	var sum uint64
	for _, id := range stores {
		sum += scores[id]
	}
	mean := float64(sum) / float64(len(stores))
	if mean == 0 {
		return false
	}
	for _, id := range stores {
		f := float64(scores[id])
		if f < mean*(1-pd.DefaultReplicaImbalance) || f > mean*(1+pd.DefaultReplicaImbalance) {
			return false
		}
	}
	return true
}

// placement is the directory's replica layout as one comparable string:
// every partition's conf_ver, voters and learners, and every store's
// placeholders. Leaders are left out.
func placement(d *pd.Directory) string {
	pids := make([]uint32, 0, len(d.Partitions))
	for pid := range d.Partitions {
		pids = append(pids, pid)
	}
	sortPIDs(pids)
	s := ""
	for _, pid := range pids {
		p := d.Partitions[pid]
		vs := slices.Clone(p.Voters)
		sortIDs(vs)
		s += fmt.Sprintf("p%d@%d%v/%v ", pid, p.ConfVer, vs, p.Learners)
	}
	ids := make([]uint64, 0, len(d.Stores))
	for id := range d.Stores {
		ids = append(ids, id)
	}
	sortIDs(ids)
	for _, id := range ids {
		if ph := d.Stores[id].Placeholders; len(ph) > 0 {
			s += fmt.Sprintf("s%d:placeholders%v ", id, ph)
		}
	}
	return s
}

// placementWatch samples PD's directory every second until stopped, and
// records every partition that came back, in any form, to a store whose
// vote it had lost within flapWindow: a move undone is the flapping
// rebalancing must never do. An add abandoned before its vote is not a
// move, and is not counted.
type placementWatch struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	errs   []string
}

// flapWindow is how soon a replica's return to a store it left counts as
// flapping. Rebalancing's moves are all within one run, so the whole run.
const flapWindow = time.Hour

func watchPlacement(t *testing.T, pdc *pd.Client) *placementWatch {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &placementWatch{cancel: cancel}
	t.Cleanup(func() { w.stop() })
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		voted := map[uint32]map[uint64]bool{}     // partition -> its voters last read
		left := map[uint32]map[uint64]time.Time{} // partition -> store -> when its vote left
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
			d, err := pdc.RefreshDirectory(dctx)
			dcancel()
			if err != nil {
				continue
			}
			now := time.Now()
			for pid, p := range d.Partitions {
				// Any form of replica counts as having come back: a
				// placeholder is the first step of an add.
				holds := map[uint64]bool{}
				for _, v := range p.Voters {
					holds[v] = true
				}
				for _, l := range p.Learners {
					holds[l] = true
				}
				for _, st := range d.Stores {
					if slices.Contains(st.Placeholders, pid) {
						holds[st.ID] = true
					}
				}
				if left[pid] == nil {
					left[pid] = map[uint64]time.Time{}
				}
				for s := range voted[pid] {
					if !holds[s] {
						left[pid][s] = now
					}
				}
				for s := range holds {
					if at, ok := left[pid][s]; ok && now.Sub(at) < flapWindow {
						w.mu.Lock()
						w.errs = append(w.errs, fmt.Sprintf(
							"partition %d came back to store %d %v after it was moved off: rebalancing flapped",
							pid, s, now.Sub(at).Round(time.Second)))
						w.mu.Unlock()
						delete(left[pid], s)
					}
				}
				cur := map[uint64]bool{}
				for _, v := range p.Voters {
					cur[v] = true
				}
				voted[pid] = cur
			}
		}
	}()
	return w
}

// stop ends the watch and returns what it found. Safe to call twice.
func (w *placementWatch) stop() []string {
	w.cancel()
	w.wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.errs...)
}

// balanced is what TestRebalanceSettles waits for: every store within
// ReplicaImbalance of the mean, by the leader-reported sizes, with no add
// under way.
func TestBalancedNeedsEveryStoreNearTheMean(t *testing.T) {
	dir := func(voters map[uint32][]uint64, learners []uint64, placeholder bool) *pd.Directory {
		d := pd.NewDirectory()
		for id := uint64(1); id <= 4; id++ {
			d.Stores[id] = &pd.Store{ID: id, PartitionBytes: map[uint32]uint64{}}
		}
		for pid, vs := range voters {
			d.Partitions[pid] = pd.PartitionMeta{ID: pid, Voters: vs, Leader: vs[0]}
			d.Stores[vs[0]].PartitionBytes[pid] = 10
		}
		if len(learners) > 0 {
			p := d.Partitions[1]
			p.Learners = learners
			d.Partitions[1] = p
		}
		if placeholder {
			d.Stores[4].Placeholders = []uint32{1}
		}
		return d
	}
	even := map[uint32][]uint64{1: {1, 2, 3}, 2: {2, 3, 4}, 3: {3, 4, 1}, 4: {4, 1, 2}}
	stores := []uint64{1, 2, 3, 4}
	if !balanced(dir(even, nil, false), stores) {
		t.Error("four stores of three replicas each are not balanced")
	}
	if balanced(dir(map[uint32][]uint64{1: {1, 2, 3}, 2: {1, 2, 3}, 3: {1, 2, 3}, 4: {1, 2, 3}}, nil, false), stores) {
		t.Error("an empty fourth store counts as balanced")
	}
	if balanced(dir(even, []uint64{4}, false), stores) {
		t.Error("a learner under way counts as balanced")
	}
	if balanced(dir(even, nil, true), stores) {
		t.Error("a placeholder under way counts as balanced")
	}
}
