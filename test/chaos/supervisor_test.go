//go:build chaos

package chaos

import (
	"syscall"
	"testing"
	"time"
)

// A cluster of real processes forms and every node answers.
func TestProcessClusterForms(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	if got := len(s.Alive()); got != 3 {
		t.Fatalf("%d of 3 nodes alive", got)
	}
	if !s.WaitLeader(t, 1, 30*time.Second) {
		t.Fatal("partition 1 never elected a leader")
	}
}

// THE GAP THIS HARNESS EXISTS FOR: SIGKILL destroys process memory, which
// is where Badger's memtable lives. The in-process harness closes stores,
// so Badger flushes and this path has never been exercised — plan 1, plan 2
// and M2-5 all carry that caveat.
func TestAKilledNodeRestartsAndRejoins(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	if !s.WaitLeader(t, 1, 30*time.Second) {
		t.Fatal("no initial leader")
	}
	victim := s.LeaderID(t, 1)
	if victim == 0 {
		t.Fatal("could not identify the leader")
	}

	s.Kill(victim) // SIGKILL, not a graceful close
	if got := len(s.Alive()); got != 2 {
		t.Fatalf("%d nodes alive after killing one of 3", got)
	}
	// The survivors must elect among themselves — 2 of 3 is quorum.
	if !s.WaitLeaderAmong(t, 1, s.Alive(), 30*time.Second) {
		t.Fatal("survivors did not re-elect after the leader was killed")
	}

	// And the killed node must come back against the same directories,
	// recovering whatever the memtable lost.
	s.Restart(t, victim)
	s.WaitReady(t)
	if !s.WaitRejoined(t, victim, 30*time.Second) {
		t.Fatal("the restarted node never rejoined the group")
	}
}

// SIGSTOP freezes a node without killing it. Named as a stand-in for a disk
// stall, and not the same thing: a real disk stall leaves the process
// answering the network while its writes hang, which is the more dangerous
// shape. See the plan header.
func TestAPausedNodeStopsAndResumes(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	victim := s.Alive()[0]

	s.Pause(victim)
	if s.Responsive(victim, 2*time.Second) {
		t.Error("a SIGSTOPped node still answered /livez")
	}
	s.Resume(victim)
	if !s.WaitResponsive(t, victim, 30*time.Second) {
		t.Error("a resumed node never answered again")
	}
}

// Killing a majority stops progress but must not corrupt anything: the
// survivor stays up and the cluster recovers when they return.
func TestLosingQuorumIsSurvivable(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	alive := s.Alive()
	s.Kill(alive[0])
	s.Kill(alive[1])
	if got := len(s.Alive()); got != 1 {
		t.Fatalf("%d alive after killing 2 of 3", got)
	}
	s.Restart(t, alive[0])
	s.Restart(t, alive[1])
	s.WaitReady(t)
	if !s.WaitLeader(t, 1, 60*time.Second) {
		t.Fatal("the cluster did not recover after quorum returned")
	}
}

// A minority partition must lose leadership; the majority must keep it.
// This is the fault a kill cannot produce: every node stays up and each
// side believes it is fine.
func TestAMinorityPartitionLosesLeadership(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	if !s.WaitLeader(t, 1, 30*time.Second) {
		t.Fatal("no initial leader")
	}
	leader := s.LeaderID(t, 1)

	var majority []uint64
	for _, id := range s.Alive() {
		if id != leader {
			majority = append(majority, id)
		}
	}
	// Isolate the leader. With CheckQuorum it must step down, and the two
	// survivors must elect between themselves.
	s.Proxy().Isolate([]uint64{leader}, majority)
	if !s.WaitLeaderAmong(t, 1, majority, 60*time.Second) {
		t.Fatal("the majority side never elected a leader after the old one was isolated")
	}

	s.Proxy().HealAll()
	if !s.WaitLeader(t, 1, 60*time.Second) {
		t.Fatal("the cluster did not settle after healing")
	}
}

// A process that ends without the harness killing it is a crash, and a
// crash must be visible: recorded, and dropped from the live set so the
// nemesis restarts it instead of waiting on a corpse. Before this, such a
// node stayed listed as running and surfaced only as "never became ready"
// ninety seconds after the run, with its log already deleted.
func TestAnExitTheHarnessDidNotAskForIsRecorded(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	s.mu.Lock()
	pid := s.procs[2].Process.Pid
	s.mu.Unlock()
	// Behind the harness's back: the same signal Kill sends, without Kill's
	// bookkeeping, which is what a daemon dying on its own looks like.
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(s.Exits()) == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	exits := s.Exits()
	if len(exits) != 1 || exits[0].ID != 2 {
		t.Fatalf("exits recorded: %v, want node 2's", exits)
	}
	if s.Running(2) {
		t.Fatal("node 2 is still listed as running after it died")
	}
	// And a kill the harness DID ask for is not a crash.
	s.Kill(1)
	time.Sleep(200 * time.Millisecond)
	if got := s.Exits(); len(got) != 1 {
		t.Fatalf("a harness kill was recorded as a crash: %v", got)
	}
}

// Kill returns only once the process is gone. A Restart that spawned on
// the heels of the signal could otherwise find its predecessor still
// holding the ports.
func TestKillReturnsOnlyOnceTheProcessIsGone(t *testing.T) {
	s := Start(t, 3)
	s.WaitReady(t)
	for round := 0; round < 5; round++ {
		s.mu.Lock()
		pid := s.procs[3].Process.Pid
		s.mu.Unlock()
		s.Kill(3)
		// Signal 0 probes for existence. Reaped, it is ESRCH; a zombie or
		// a still-dying process answers as present.
		if err := syscall.Kill(pid, 0); err == nil {
			t.Fatalf("round %d: Kill returned with pid %d still present", round, pid)
		}
		s.Restart(t, 3)
		if !s.WaitResponsive(t, 3, 30*time.Second) {
			s.explainUnready(t, 3)
			t.Fatalf("round %d: node 3 did not come back", round)
		}
	}
	if exits := s.Exits(); len(exits) != 0 {
		t.Fatalf("unexpected exits: %v", exits)
	}
}
