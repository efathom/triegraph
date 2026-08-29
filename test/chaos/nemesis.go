//go:build chaos

package chaos

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"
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
}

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
		switch r.Intn(3) {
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
