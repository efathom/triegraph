//go:build chaos

package chaos

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// Event is one fault, recorded so a failing run can be read and replayed.
type Event struct {
	At     time.Duration
	Kind   string
	Target string
}

func (e Event) String() string {
	return fmt.Sprintf("%7.1fs  %-10s %s", e.At.Seconds(), e.Kind, e.Target)
}

// NemesisConfig configures a fault schedule.
type NemesisConfig struct {
	// Seed makes the run replayable. A nemesis that cannot reproduce its
	// own failure is a random number generator.
	Seed int64
	// Period is how often a fault is introduced or healed.
	Period time.Duration
	// PD, when set, adds topology faults to the schedule: a split of a
	// random partition, and a merge of one into its neighbour. They go
	// through PD's RequestOperator, so the partition leader carries them
	// out on its next heartbeat while the workload is writing to it.
	// Nothing to heal: a split partition is a legitimate topology, and a
	// later merge draw folds it back.
	PD *pd.Client
}

// Nemesis breaks a cluster on a schedule.
//
// Faults are drawn against QUORUM: never more than one node down at a time,
// and the previous fault is healed before the next is applied. A workload
// that cannot commit proves nothing about whether commits are correct.
//
// The consequence is that this harness does NOT test loss of quorum. That
// case is covered statically by TestLosingQuorumIsSurvivable.
type Nemesis struct {
	s   *Supervisor
	cfg NemesisConfig
	t   *testing.T
	// lastPIDs is the partition set the last directory read showed, and
	// topologyChanges how many reads found it changed: the evidence that
	// a requested split or merge actually happened, which the request's
	// success alone does not give.
	lastPIDs        []uint32
	topologyChanges int
}

// TopologyChanges reports how many times a directory read found the
// partition set changed since the previous one.
func (n *Nemesis) TopologyChanges() int { return n.topologyChanges }

func NewNemesis(t *testing.T, s *Supervisor, cfg NemesisConfig) *Nemesis {
	if cfg.Period <= 0 {
		cfg.Period = 3 * time.Second
	}
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	return &Nemesis{s: s, cfg: cfg, t: t}
}

// Run applies faults until the context ends, healing everything before it
// returns so the final state is comparable.
func (n *Nemesis) Run(ctx context.Context) []Event {
	r := rand.New(rand.NewSource(n.cfg.Seed))
	start := time.Now()
	var log []Event
	record := func(kind, target string) {
		e := Event{At: time.Since(start), Kind: kind, Target: target}
		log = append(log, e)
		n.t.Log("nemesis " + e.String())
	}

	all := n.s.AllIDs()
	tick := time.NewTicker(n.cfg.Period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			n.healAll(record)
			return log
		case <-tick.C:
		}

		// Heal first, always. Overlapping faults can exceed a minority even
		// when each one alone does not.
		n.healAll(record)
		// Give the cluster a moment to re-elect before breaking it again,
		// or the workload spends the whole run in leaderless retry.
		select {
		case <-ctx.Done():
			n.healAll(record)
			return log
		case <-time.After(n.cfg.Period / 2):
		}

		victim := all[r.Intn(len(all))]
		kinds := 3
		if n.cfg.PD != nil {
			kinds = 5
		}
		switch r.Intn(kinds) {
		case 3:
			n.requestTopology(record, rpc.Operator_SPLIT, r)
			continue
		case 4:
			n.requestTopology(record, rpc.Operator_MERGE, r)
			continue
		case 0:
			record("kill", fmt.Sprintf("node %d", victim))
			n.s.Kill(victim)
		case 1:
			record("pause", fmt.Sprintf("node %d (SIGSTOP; disk-stall stand-in)", victim))
			n.s.Pause(victim)
		default:
			var other []uint64
			for _, id := range all {
				if id != victim {
					other = append(other, id)
				}
			}
			record("partition", fmt.Sprintf("node %d from the rest", victim))
			n.s.Proxy().Isolate([]uint64{victim}, other)
		}
	}
}

// requestTopology asks PD for a split or merge of a random partition.
//
// A split needs a range wide enough to cut; a merge needs a neighbour, so
// it is only drawn once a split has produced one. The request is best
// effort: PD unreachable, or nothing eligible, is recorded and the draw is
// spent -- the nemesis must not block on the control plane.
func (n *Nemesis) requestTopology(record func(kind, target string), kind rpc.Operator_Kind, r *rand.Rand) {
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Period/2)
	defer cancel()
	n.cfg.PD.InvalidateDirectory()
	d, err := n.cfg.PD.Directory(ctx)
	if err != nil {
		record("topology", fmt.Sprintf("%v: no directory: %v", kind, err))
		return
	}
	pids := make([]uint32, 0, len(d.Partitions))
	for pid := range d.Partitions {
		pids = append(pids, pid)
	}
	sortPIDs(pids)
	if n.lastPIDs != nil && !slices.Equal(pids, n.lastPIDs) {
		n.topologyChanges++
		record("topology", fmt.Sprintf("partitions %v -> %v", n.lastPIDs, pids))
	}
	n.lastPIDs = pids

	var eligible []uint32
	for pid, p := range d.Partitions {
		switch kind {
		case rpc.Operator_SPLIT:
			if _, ok := pd.SplitPoint(p); ok {
				eligible = append(eligible, pid)
			}
		case rpc.Operator_MERGE:
			if len(d.Partitions) > 1 && !p.Range.Empty() {
				eligible = append(eligible, pid)
			}
		}
	}
	if len(eligible) == 0 {
		record("topology", fmt.Sprintf("%v: nothing eligible among %d partitions", kind, len(d.Partitions)))
		return
	}
	sortPIDs(eligible) // the draw must be a function of the seed, not of map order
	pid := eligible[r.Intn(len(eligible))]
	if err := n.cfg.PD.RequestOperator(ctx, kind, pid); err != nil {
		record("topology", fmt.Sprintf("%v of partition %d: request failed: %v", kind, pid, err))
		return
	}
	record(strings.ToLower(kind.String()), fmt.Sprintf("partition %d (of %d)", pid, len(d.Partitions)))
}

func sortPIDs(xs []uint32) {
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
}

// healAll undoes every fault: links restored, paused nodes resumed, killed
// nodes restarted.
func (n *Nemesis) healAll(record func(kind, target string)) {
	n.s.Proxy().HealAll()
	for _, id := range n.s.AllIDs() {
		n.s.Resume(id)
	}
	for _, id := range n.s.AllIDs() {
		if !n.s.Running(id) {
			record("restart", fmt.Sprintf("node %d", id))
			n.s.Restart(n.t, id)
		}
	}
}
