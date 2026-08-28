//go:build chaos

// Package chaos runs a triegraph cluster as real OS processes and breaks
// it on purpose.
//
// Real processes, because SIGKILL is the point: it destroys process memory,
// which is where Badger's memtable lives. The in-process harness in
// test/cluster closes its stores, so Badger flushes and that path has never
// been tested — a caveat carried by plan 1, plan 2 and M2-5 alike.
//
// Note what SIGKILL does NOT test: the OS page cache survives process
// death, so data written and not fsynced is still there. Losing that needs
// a machine crash, which needs hardware or a fault-injecting filesystem.
package chaos

import (
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// NodeSpec is one node's identity and addresses.
//
// BindAddr is where the node listens; peers dial a per-link proxy address
// instead, so a test can sever one direction of one link (see proxy.go).
type NodeSpec struct {
	ID       uint64
	BindAddr string
	HTTPAddr string
	Dir      string
}

// Supervisor owns a cluster of processes.
type Supervisor struct {
	bin   string
	specs map[uint64]NodeSpec
	procs map[uint64]*exec.Cmd
	ids   []uint64
	dir   string
	proxy *LinkProxy
	role  string
}

// BuildDaemon compiles cmd/triegraphd once per test binary.
func BuildDaemon(t *testing.T) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "triegraphd")
	cmd := exec.Command("go", "build", "-o", out, "triegraph/cmd/triegraphd")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build triegraphd: %v\n%s", err, b)
	}
	return out
}

// Start brings up n storage nodes, all voters in one partition.
func Start(t *testing.T, n int) *Supervisor {
	t.Helper()
	s := &Supervisor{
		bin:   BuildDaemon(t),
		specs: map[uint64]NodeSpec{},
		procs: map[uint64]*exec.Cmd{},
		dir:   t.TempDir(),
		role:  "storage",
	}
	for i := 1; i <= n; i++ {
		id := uint64(i)
		s.ids = append(s.ids, id)
		s.specs[id] = s.makeSpec(t, id)
	}

	backends := map[uint64]string{}
	for id, spec := range s.specs {
		backends[id] = spec.BindAddr
	}
	s.proxy = NewLinkProxy(t, backends, s.ids)

	for _, id := range s.ids {
		s.writeConfig(t, id, s.ids)
	}
	for _, id := range s.ids {
		s.spawn(t, id)
	}
	t.Cleanup(s.StopAll)
	return s
}

func (s *Supervisor) makeSpec(t *testing.T, id uint64) NodeSpec {
	t.Helper()
	dir := filepath.Join(s.dir, "n"+strconv.FormatUint(id, 10))
	for _, sub := range []string{"raft", "data"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Reserved and released immediately before the process binds them.
	// Unlike test/cluster's harness this cannot hand a listener over — the
	// server is a different process — so the window is real. If it ever
	// flakes the fix is a retry on startup, not a longer sleep.
	bind, bl := reservePort(t)
	httpA, hl := reservePort(t)
	_ = bl.Close()
	_ = hl.Close()
	return NodeSpec{ID: id, BindAddr: bind, HTTPAddr: httpA, Dir: dir}
}

// writeConfig emits the JSON cluster.Config the daemon reads.
//
// Peers point at THIS node's proxy addresses, so every ordered pair has its
// own listener and a test can cut one direction of one link. Every node's
// config therefore names different addresses for the same peer.
func (s *Supervisor) writeConfig(t *testing.T, id uint64, voters []uint64) {
	t.Helper()
	peers := map[string]string{}
	for _, v := range voters {
		if v == id {
			peers[strconv.FormatUint(v, 10)] = s.specs[id].BindAddr
			continue
		}
		peers[strconv.FormatUint(v, 10)] = s.proxy.Addr(id, v)
	}
	parts := map[string]any{"1": map[string]any{"voters": voters}}
	cfg := map[string]any{
		"node_id":    id,
		"addr":       s.specs[id].BindAddr,
		"peers":      peers,
		"partitions": parts,
		"raft_dir":   filepath.Join(s.specs[id].Dir, "raft"),
		"data_dir":   filepath.Join(s.specs[id].Dir, "data"),
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.configPath(id), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func (s *Supervisor) configPath(id uint64) string {
	return filepath.Join(s.specs[id].Dir, "cluster.json")
}

func (s *Supervisor) logPath(id uint64) string {
	return filepath.Join(s.specs[id].Dir, "log.txt")
}

func (s *Supervisor) spawn(t *testing.T, id uint64) {
	t.Helper()
	logf, err := os.OpenFile(s.logPath(id), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(s.bin,
		"--role="+s.role,
		"--cluster-config", s.configPath(id),
		"--http", s.specs[id].HTTPAddr)
	cmd.Stdout, cmd.Stderr = logf, logf
	// Its own process group, so a kill reaches this node and nothing else.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("spawn node %d: %v", id, err)
	}
	s.procs[id] = cmd
	// Reaped in the background: without a Wait the process stays a zombie
	// after a kill.
	go func() { _ = cmd.Wait() }()
}

// Kill sends SIGKILL. Not SIGTERM: the point is to destroy process memory
// without giving Badger a chance to flush.
func (s *Supervisor) Kill(id uint64) {
	if c, ok := s.procs[id]; ok && c.Process != nil {
		_ = c.Process.Signal(syscall.SIGKILL)
		delete(s.procs, id)
	}
}

// Pause freezes a node with SIGSTOP — this harness's stand-in for a disk
// stall. It is not one: a real stall leaves the process answering the
// network while its writes hang. See the package plan.
func (s *Supervisor) Pause(id uint64) { s.signal(id, syscall.SIGSTOP) }

// Resume unfreezes a paused node.
func (s *Supervisor) Resume(id uint64) { s.signal(id, syscall.SIGCONT) }

func (s *Supervisor) signal(id uint64, sig syscall.Signal) {
	if c, ok := s.procs[id]; ok && c.Process != nil {
		_ = c.Process.Signal(sig)
	}
}

// Restart respawns a killed node against the same directories.
func (s *Supervisor) Restart(t *testing.T, id uint64) {
	t.Helper()
	s.Kill(id)
	s.spawn(t, id)
}

// Alive lists the nodes currently running, ascending.
func (s *Supervisor) Alive() []uint64 {
	out := make([]uint64, 0, len(s.procs))
	for id := range s.procs {
		out = append(out, id)
	}
	sortIDs(out)
	return out
}

// AllIDs lists every node ever started, running or not. The nemesis needs
// this to know what to bring back.
func (s *Supervisor) AllIDs() []uint64 {
	out := append([]uint64(nil), s.ids...)
	sortIDs(out)
	return out
}

// Running reports whether one node is up.
func (s *Supervisor) Running(id uint64) bool {
	_, ok := s.procs[id]
	return ok
}

// Proxy is the link layer, for a nemesis that wants to cut rather than kill.
func (s *Supervisor) Proxy() *LinkProxy { return s.proxy }

func (s *Supervisor) StopAll() {
	for id := range s.procs {
		// Resume first: SIGKILL is not delivered to a SIGSTOPped process
		// until it is continued, so a paused node would leak.
		s.signal(id, syscall.SIGCONT)
		s.Kill(id)
	}
}

// Responsive reports whether a node answers /livez within d.
func (s *Supervisor) Responsive(id uint64, d time.Duration) bool {
	cl := &http.Client{Timeout: d}
	resp, err := cl.Get("http://" + s.specs[id].HTTPAddr + "/livez")
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode == http.StatusOK
}

// WaitReady blocks until every live node answers /livez.
func (s *Supervisor) WaitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for _, id := range s.Alive() {
		for !s.Responsive(id, time.Second) {
			if time.Now().After(deadline) {
				t.Fatalf("node %d never became ready", id)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// WaitResponsive blocks until one node answers.
func (s *Supervisor) WaitResponsive(t *testing.T, id uint64, d time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if s.Responsive(id, time.Second) {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

// LeaderID reads leadership out of the daemon logs.
//
// There is no endpoint that reports it. Adding one purely for a test would
// widen an admin surface that carries no authentication (spec §11.3 is M5),
// so this parses the raft log line instead — accepting that it couples the
// harness to a format etcd/raft owns. If that changes this breaks loudly,
// which is the acceptable failure.
func (s *Supervisor) LeaderID(t *testing.T, pid uint32) uint64 {
	t.Helper()
	best, bestTerm := uint64(0), uint64(0)
	for _, id := range s.Alive() {
		term, leading := lastLeaderTerm(s.logPath(id))
		if leading && term >= bestTerm {
			best, bestTerm = id, term
		}
	}
	return best
}

// lastLeaderTerm returns the highest term this node's log says it became
// leader at, and whether it has since stepped down at a term at least as
// high.
func lastLeaderTerm(path string) (uint64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	var term uint64
	leading := false
	for _, line := range strings.Split(string(b), "\n") {
		switch {
		case strings.Contains(line, "became leader at term "):
			if v, ok := termOf(line, "became leader at term "); ok {
				term, leading = v, true
			}
		case strings.Contains(line, "became follower at term "):
			if v, ok := termOf(line, "became follower at term "); ok && v >= term {
				term, leading = v, false
			}
		}
	}
	return term, leading
}

func termOf(line, marker string) (uint64, bool) {
	i := strings.Index(line, marker)
	if i < 0 {
		return 0, false
	}
	rest := strings.TrimSpace(line[i+len(marker):])
	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, false
	}
	v, err := strconv.ParseUint(rest[:end], 10, 64)
	return v, err == nil
}

// WaitLeader blocks until some live node reports leadership of pid.
func (s *Supervisor) WaitLeader(t *testing.T, pid uint32, d time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if s.LeaderID(t, pid) != 0 {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}

// WaitLeaderAmong blocks until the leader is one of ids — the assertion
// after killing a leader, where "someone leads" is not enough.
func (s *Supervisor) WaitLeaderAmong(t *testing.T, pid uint32, ids []uint64, d time.Duration) bool {
	t.Helper()
	want := map[uint64]bool{}
	for _, id := range ids {
		want[id] = true
	}
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if want[s.LeaderID(t, pid)] {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}

// WaitRejoined blocks until a restarted node has taken a place in the
// current term — evidence it recovered its store and rejoined the group,
// not merely that its HTTP port opened.
//
// The signal is a `became leader`/`became follower` line AFTER the last
// `newRaft` line, which etcd/raft writes when a node constructs its raft
// state from storage on startup. Counting log lines instead does not work:
// a restarted node logs a burst while it starts and then goes quiet as a
// settled follower, so a threshold either fires before it has joined
// anything or never fires at all.
func (s *Supervisor) WaitRejoined(t *testing.T, id uint64, d time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if rejoinedAfterRestart(s.logPath(id)) {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}

// rejoinedAfterRestart reports whether the node settled into a role after
// its most recent startup.
func rejoinedAfterRestart(path string) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	lines := strings.Split(string(b), "\n")
	last := -1
	for i, l := range lines {
		if strings.Contains(l, "newRaft ") {
			last = i
		}
	}
	if last < 0 {
		return false
	}
	for _, l := range lines[last+1:] {
		if strings.Contains(l, "became follower at term ") ||
			strings.Contains(l, "became leader at term ") {
			return true
		}
	}
	return false
}

func sortIDs(xs []uint64) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && xs[j] < xs[j-1]; j-- {
			xs[j], xs[j-1] = xs[j-1], xs[j]
		}
	}
}

func reservePort(t *testing.T) (string, net.Listener) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l.Addr().String(), l
}
