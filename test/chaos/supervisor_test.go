//go:build chaos

package chaos

import (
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
