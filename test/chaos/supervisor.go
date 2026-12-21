//go:build chaos || boltgate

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
//
// # What this harness found
//
// TestNemesisLosesNothing used to FAIL its bank-invariant assertion roughly
// one run in three, with all six replicas converged and byte-identical —
// value destroyed above the replication layer, in internal/txn's 2PC. That
// defect was root-caused and fixed (replicated commands, not effects; see
// IMPLEMENTATION-STATUS.md §4, M2-8), and the 30-minute exit run PASSED 4/4
// on 2026-08-30. A red bank invariant today is a live defect, not the old
// background rate — investigate it; see the status file's M2-8 open-issues
// register for what is still outstanding (liveness, split/move under load,
// NFR-2/3/8 on real hardware, clock skew, snapshot retry).
//
// Two harness confounds were ruled out first, each by fixing it and
// re-running:
//
//   - Workers transferred while the seeding worker was still retrying its
//     seed, which reset balances underneath them. Fixed with a marker file
//     the seeder writes and the others wait for.
//   - The final balance read was served by whichever node was lowest
//     numbered, which in one run was 2870 entries behind, and the read had
//     no barrier — so it silently omitted commits at or below its own read
//     timestamp. Worked around by quiescing first; fixed properly since,
//     TxnRouter.Get takes a read barrier.
//
// Neither explains a violation with all replicas converged and identical,
// which is what run 2 above shows. The exact mechanism in 2PC has not been
// isolated.
package chaos

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	// BoltAddr is where a storage daemon started with --bolt serves Bolt
	// (StartDaemons). Reserved for every node; unused by the others.
	BoltAddr string
	Dir      string
}

// Supervisor owns a cluster of processes.
type Supervisor struct {
	bin   string
	specs map[uint64]NodeSpec
	// mu guards procs, expected and exits: the reaper goroutine behind
	// every spawn writes them when its process ends.
	mu    sync.Mutex
	procs map[uint64]*exec.Cmd
	// expected marks processes the harness itself killed, so the reaper
	// can tell a SIGKILL it sent from a daemon that died on its own.
	expected map[*exec.Cmd]bool
	// done is closed by the reaper once a process has been waited for.
	done map[*exec.Cmd]chan struct{}
	// exits is every process that ended WITHOUT being killed by the
	// harness. Under a nemesis that only kills, pauses and cuts links, a
	// daemon exiting on its own is a defect, and one that used to be
	// invisible: procs still listed it, so nothing restarted it and nothing
	// reported it, until WaitReady timed out on it 90 s after the run and
	// said "never became ready" -- which was true, and said nothing.
	exits []Exit
	ids   []uint64
	dir   string
	proxy *LinkProxy
	role  string
	// cfgFlag is --cluster-config for storage nodes and --pd-config for PD.
	cfgFlag string
	// extraArgs adds per-node flags, for a worker that needs to know where
	// PD is and where to write its logs.
	extraArgs func(id uint64) []string
	// parts is how many partitions every node hosts.
	parts int
	// storeCount, on a PD supervisor, is how many storage nodes the
	// cluster it serves has: the voter count its replica policy keeps.
	storeCount int
	// managed is the managed_store every node's config states. False for
	// the Percolator bank, which has always run unmanaged; StartDaemons
	// sets it, since a fresh multi-node directory refuses to start
	// without an explicit setting.
	managed bool
	// placement, when set, is each partition's voters; otherwise every
	// node is a voter of every partition.
	placement map[uint32][]uint64
	// env adds per-node environment variables (StartDaemons' crashpoints).
	env func(id uint64) []string
	// gone are the nodes Replace stopped for good: never restarted, and
	// left out of Members; joined, the nodes AddNode started. Both under
	// mu, as are ids and specs once the cluster is up: the reaper reads
	// specs for a log's path.
	gone   map[uint64]bool
	joined map[uint64]bool
}

// storageKnobs are environment variables every spawned node is given, and
// storageTags build tags every daemon is built with. A chaos build sets
// both (copies_chaos.go), so that its nodes send partition copies under
// faults; a build for the Bolt gate leaves them empty.
var (
	storageKnobs []string
	storageTags  []string
)

// Exit is a process that ended without the harness killing it.
type Exit struct {
	ID  uint64
	At  time.Time
	Err error // cmd.Wait's error: the exit status, or nil for a clean exit 0
	// Tail is the end of the node's log as it stood when the process
	// ended, captured by the reaper. A restarted node appends to the same
	// file, so by the time the run is judged the reason is thousands of
	// lines up and the dump's tail shows the successor's election chatter
	// -- which is how a 30-minute run reported "exit status 1" and nothing
	// else.
	Tail []string
}

func (e Exit) String() string {
	s := fmt.Sprintf("node %d exited on its own at %s: %v", e.ID, e.At.Format("15:04:05.000"), e.Err)
	if len(e.Tail) > 0 {
		s += fmt.Sprintf("\n  log at exit (last %d lines):", len(e.Tail))
		for _, ln := range e.Tail {
			s += "\n    " + ln
		}
	}
	return s
}

// logTail returns the last n lines of a node's log.
func (s *Supervisor) logTail(id uint64, n int) []string {
	b, err := os.ReadFile(s.logPath(id))
	if err != nil {
		return []string{fmt.Sprintf("(no log: %v)", err)}
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines
}

// errNoSnapshot means no worker produced a final balance reading.
var errNoSnapshot = errors.New("chaos: no worker wrote a balance snapshot")

// BuildDaemon compiles cmd/triegraphd once per test binary.
func BuildDaemon(t *testing.T) string { return BuildDaemonTags(t) }

// BuildDaemonTags compiles cmd/triegraphd with build tags (crashpoints,
// for a gate that stops a coordinator at an exact commit stage).
func BuildDaemonTags(t *testing.T, tags ...string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "triegraphd")
	args := []string{"build", "-o", out}
	if len(tags) > 0 {
		args = append(args, "-tags", strings.Join(tags, ","))
	}
	cmd := exec.Command("go", append(args, "triegraph/cmd/triegraphd")...)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build triegraphd: %v\n%s", err, b)
	}
	return out
}

// Start brings up n storage nodes, all voters in one partition.
func Start(t *testing.T, n int) *Supervisor {
	t.Helper()
	s := &Supervisor{
		bin:      BuildDaemon(t),
		specs:    map[uint64]NodeSpec{},
		procs:    map[uint64]*exec.Cmd{},
		expected: map[*exec.Cmd]bool{},
		done:     map[*exec.Cmd]chan struct{}{},
		dir:      t.TempDir(),
		role:     "storage",
		cfgFlag:  "--cluster-config",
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
	s.keepLogsOnFailure(t)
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
	boltA, ol := reservePort(t)
	_ = bl.Close()
	_ = hl.Close()
	_ = ol.Close()
	return NodeSpec{ID: id, BindAddr: bind, HTTPAddr: httpA, BoltAddr: boltA, Dir: dir}
}

// writeConfig emits the JSON cluster.Config the daemon reads.
//
// Peers point at THIS node's proxy addresses, so every ordered pair has its
// own listener and a test can cut one direction of one link. Every node's
// config therefore names different addresses for the same peer.
func (s *Supervisor) writeConfig(t *testing.T, id uint64, voters []uint64) {
	t.Helper()
	if s.isJoined(id) {
		s.writeJoinerConfig(t, id)
		return
	}
	peers := map[string]string{}
	for _, v := range voters {
		if v == id {
			peers[strconv.FormatUint(v, 10)] = s.specs[id].BindAddr
			continue
		}
		peers[strconv.FormatUint(v, 10)] = s.proxy.Addr(id, v)
	}
	// Two partitions, so accounts spread across both and most transfers
	// take the 2PC path. One partition would exercise 1PC only, which is
	// not the code this harness exists to break.
	parts := map[string]any{}
	for p := 1; p <= s.partitions(); p++ {
		pv := voters
		if v, ok := s.placement[uint32(p)]; ok {
			pv = v
		}
		parts[strconv.Itoa(p)] = map[string]any{"voters": pv}
	}
	cfg := map[string]any{
		"node_id":    id,
		"addr":       s.specs[id].BindAddr,
		"peers":      peers,
		"partitions": parts,
		"raft_dir":   filepath.Join(s.specs[id].Dir, "raft"),
		"data_dir":   filepath.Join(s.specs[id].Dir, "data"),
		// Fast heartbeats, so a requested split reaches the leader
		// within the nemesis's period rather than several periods later.
		"heartbeat_interval": int64(time.Second), // nanoseconds: the field is a time.Duration
		// The bank runs on the Percolator keyspace over an unmanaged
		// store, as it always has: explicit, so the managed default for a
		// new directory (the workers link PD) does not change it.
		// StartDaemons' clusters are managed, and say so just as
		// explicitly: a fresh multi-node directory refuses to guess.
		"managed_store": s.managed,
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.configPath(id), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// writeJoinerConfig is the config of a node that joins a running cluster:
// it names only itself and no partition, so it finds its peers, and they
// find it, through PD. Everything else is as every other node has it. The
// chaos build dials the proxy's pair links instead, from the node's peer
// address file (writePeerFiles).
func (s *Supervisor) writeJoinerConfig(t *testing.T, id uint64) {
	t.Helper()
	spec := s.spec(id)
	cfg := map[string]any{
		"node_id":            id,
		"addr":               spec.BindAddr,
		"advertise_addr":     spec.BindAddr,
		"peers":              map[string]string{strconv.FormatUint(id, 10): spec.BindAddr},
		"partitions":         map[string]any{},
		"raft_dir":           filepath.Join(spec.Dir, "raft"),
		"data_dir":           filepath.Join(spec.Dir, "data"),
		"heartbeat_interval": int64(time.Second),
		"managed_store":      s.managed,
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.configPath(id), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func (s *Supervisor) isJoined(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.joined[id]
}

// peerFile is node id's chaos peer address file
// (TRIEGRAPH_CHAOS_PEER_ADDRS_FILE): the proxy link to dial for each peer
// a node finds through PD. Written for every member when a node joins.
func (s *Supervisor) peerFile(id uint64) string {
	return filepath.Join(s.specs[id].Dir, "peer-addrs.json")
}

// writePeerFiles writes every member's peer address file: for each other
// member, the proxy link from it to that member. A node that joined is
// found through PD, which has one address for it; the file is what puts
// a per-pair link, which Isolate can cut, under every direction of every
// pair.
func (s *Supervisor) writePeerFiles(t *testing.T) {
	t.Helper()
	members := s.Members()
	for _, from := range members {
		addrs := map[string]string{}
		for _, to := range members {
			if a := s.proxy.Addr(from, to); to != from && a != "" {
				addrs[strconv.FormatUint(to, 10)] = a
			}
		}
		b, err := json.Marshal(addrs)
		if err != nil {
			t.Fatal(err)
		}
		// Renamed into place: a node reads the file on every lookup.
		tmp := s.peerFile(from) + ".tmp"
		if err := os.WriteFile(tmp, b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, s.peerFile(from)); err != nil {
			t.Fatal(err)
		}
	}
}

// spec is one node's NodeSpec, read under mu: AddNode adds to specs while
// the reaper may be reading it.
func (s *Supervisor) spec(id uint64) NodeSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.specs[id]
}

func (s *Supervisor) configPath(id uint64) string {
	return filepath.Join(s.specs[id].Dir, "cluster.json")
}

func (s *Supervisor) logPath(id uint64) string {
	return filepath.Join(s.specs[id].Dir, "log.txt")
}

// AddNode starts a new node under a fresh id, one above every id this
// supervisor has started, with an empty data directory and a config that
// names only itself: it joins through PD, as an operator adds a node. The
// proxy gets a link each way between it and every member, and every
// member's peer address file names them, so the nemesis can cut it off
// from any one node, both ways, as it can the others.
func (s *Supervisor) AddNode(t *testing.T) uint64 {
	t.Helper()
	members := s.Members()
	id := s.AllIDs()[len(s.AllIDs())-1] + 1
	spec := s.makeSpec(t, id)
	for _, m := range members {
		s.proxy.AddPair(t, m, id, spec.BindAddr)
		s.proxy.AddPair(t, id, m, s.spec(m).BindAddr)
	}
	s.mu.Lock()
	s.specs[id] = spec
	s.ids = append(s.ids, id)
	if s.joined == nil {
		s.joined = map[uint64]bool{}
	}
	s.joined[id] = true
	s.mu.Unlock()
	s.writePeerFiles(t)
	s.writeJoinerConfig(t, id)
	s.spawn(t, id)
	return id
}

// Replace stops node old for good, as a node whose disks died: killed, its
// raft and data directories wiped, and never started again under its id
// (PD would refuse it: its identity is gone). A fresh node joins in its
// place under a new id (AddNode), and the cluster must repair onto it. The
// old node's log and operation log stay, for the verdict.
func (s *Supervisor) Replace(t *testing.T, old uint64) (newID uint64) {
	t.Helper()
	s.mu.Lock()
	if s.gone == nil {
		s.gone = map[uint64]bool{}
	}
	s.gone[old] = true
	s.mu.Unlock()
	// Resumed first: a SIGSTOPped process takes no SIGKILL until continued.
	s.Resume(old)
	s.Kill(old)
	for _, sub := range []string{"raft", "data"} {
		if err := os.RemoveAll(filepath.Join(s.Dir(old), sub)); err != nil {
			t.Fatalf("wipe node %d: %v", old, err)
		}
	}
	return s.AddNode(t)
}

// Gone reports whether Replace stopped a node for good.
func (s *Supervisor) Gone(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gone[id]
}

// Members lists the nodes that are part of the cluster, running or not:
// every node started, less those Replace stopped for good. Ascending.
func (s *Supervisor) Members() []uint64 {
	var out []uint64
	for _, id := range s.AllIDs() {
		if !s.Gone(id) {
			out = append(out, id)
		}
	}
	return out
}

func (s *Supervisor) spawn(t *testing.T, id uint64) {
	t.Helper()
	logf, err := os.OpenFile(s.logPath(id), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{s.cfgFlag, s.configPath(id), "--http", s.specs[id].HTTPAddr, "--pprof"}
	if s.role != "" {
		args = append([]string{"--role=" + s.role}, args...)
	}
	if s.extraArgs != nil {
		args = append(args, s.extraArgs(id)...)
	}
	cmd := exec.Command(s.bin, args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if s.env != nil || len(storageKnobs) > 0 {
		cmd.Env = append(os.Environ(), storageKnobs...)
		if len(storageKnobs) > 0 && s.role != "pd" {
			cmd.Env = append(cmd.Env, "TRIEGRAPH_CHAOS_PEER_ADDRS_FILE="+s.peerFile(id))
		}
		if s.env != nil {
			cmd.Env = append(cmd.Env, s.env(id)...)
		}
	}
	// Its own process group, so a kill reaches this node and nothing else.
	//
	// The cost: if the TEST process dies abruptly its children survive,
	// because they are no longer in its group. Observed — killing a chaos
	// run left eight orphaned daemons holding ports and CPU, which then
	// contaminated the next run. StopAll runs from t.Cleanup and covers
	// every ordinary exit; a SIGKILLed test binary is the case that leaks,
	// and `pkill -f chaos-worker` is the cleanup.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("spawn node %d: %v", id, err)
	}
	done := make(chan struct{})
	s.mu.Lock()
	s.procs[id] = cmd
	s.done[cmd] = done
	s.mu.Unlock()
	// Reaped in the background: without a Wait the process stays a zombie
	// after a kill. An exit the harness did not ask for is recorded and
	// the node dropped from procs, so the nemesis restarts it as it would
	// a killed one and the run's verdict can name it.
	go func() {
		err := cmd.Wait()
		s.mu.Lock()
		defer s.mu.Unlock()
		close(done)
		delete(s.done, cmd)
		if s.procs[id] == cmd {
			delete(s.procs, id)
		}
		if s.expected[cmd] {
			delete(s.expected, cmd)
			return
		}
		s.exits = append(s.exits, Exit{ID: id, At: time.Now(), Err: err, Tail: s.logTail(id, 40)})
	}()
}

// Terminate sends SIGTERM: the one graceful stop, which a worker answers
// by writing its balance snapshot and exiting. Expected, so the exit is
// not a crash; the node leaves the live set when the process ends.
func (s *Supervisor) Terminate(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.procs[id]; ok && c.Process != nil {
		s.expected[c] = true
		_ = c.Process.Signal(syscall.SIGTERM)
	}
}

// Exits lists every process that ended without the harness killing it,
// in the order they did.
func (s *Supervisor) Exits() []Exit {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Exit(nil), s.exits...)
}

// Kill sends SIGKILL. Not SIGTERM: the point is to destroy process memory
// without giving Badger a chance to flush.
//
// It returns only once the process is GONE, not merely signalled. SIGKILL
// is delivered asynchronously, and a Restart that spawned the successor
// on the heels of the signal could find the old incarnation still holding
// the Raft and HTTP ports for a few more milliseconds. The successor then
// lost the bind: for the Raft port a fatal error, for the HTTP port -- as
// the daemon was written -- a logged one, leaving a node that ran but
// never answered /livez. That is the shape of "node N never became ready"
// in two of about twenty-six nemesis runs, at one restart in thousands.
func (s *Supervisor) Kill(id uint64) {
	s.mu.Lock()
	c, ok := s.procs[id]
	if !ok || c.Process == nil {
		s.mu.Unlock()
		return
	}
	// Marked before the signal: the reaper may run before this returns,
	// and must not report the kill as a crash.
	s.expected[c] = true
	done := s.done[c]
	_ = c.Process.Signal(syscall.SIGKILL)
	delete(s.procs, id)
	s.mu.Unlock()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		// SIGKILL cannot be refused; only a process stuck in the kernel
		// (uninterruptible I/O) outlives it this long. Carry on rather
		// than hang the nemesis, and let the port collision, if it comes,
		// be reported as the exit it now is.
	}
}

// Pause freezes a node with SIGSTOP — this harness's stand-in for a disk
// stall. It is not one: a real stall leaves the process answering the
// network while its writes hang. See the package plan.
func (s *Supervisor) Pause(id uint64) { s.signal(id, syscall.SIGSTOP) }

// Resume unfreezes a paused node.
func (s *Supervisor) Resume(id uint64) { s.signal(id, syscall.SIGCONT) }

func (s *Supervisor) signal(id uint64, sig syscall.Signal) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
	s.mu.Lock()
	defer s.mu.Unlock()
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
	s.mu.Lock()
	out := append([]uint64(nil), s.ids...)
	s.mu.Unlock()
	sortIDs(out)
	return out
}

// Running reports whether one node is up.
func (s *Supervisor) Running(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.procs[id]
	return ok
}

// Proxy is the link layer, for a nemesis that wants to cut rather than kill.
func (s *Supervisor) Proxy() *LinkProxy { return s.proxy }

func (s *Supervisor) StopAll() {
	for _, id := range s.Alive() {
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
//
// A node that does not is explained before the test dies: whether its
// process is still there, and the end of its log. t.TempDir takes the log
// with it on the way out, so this is the one chance to read it.
func (s *Supervisor) WaitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for _, id := range s.Alive() {
		for !s.Responsive(id, time.Second) {
			if time.Now().After(deadline) {
				s.explainUnready(t, id)
				t.Fatalf("node %d never became ready", id)
			}
			if !s.Running(id) {
				// Ended while we waited. Explained by the same path;
				// the exit itself is on record for the verdict.
				s.explainUnready(t, id)
				t.Fatalf("node %d exited while becoming ready", id)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (s *Supervisor) explainUnready(t *testing.T, id uint64) {
	t.Helper()
	for _, e := range s.Exits() {
		if e.ID == id {
			t.Log(e.String())
		}
	}
	if s.Running(id) {
		t.Logf("node %d: process is still running and not answering /livez at %s",
			id, s.specs[id].HTTPAddr)
	}
	b, err := os.ReadFile(s.logPath(id))
	if err != nil {
		t.Logf("node %d: no log (%v)", id, err)
		return
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	const tail = 40
	from := max(len(lines)-tail, 0)
	t.Logf("node %d: last %d of %d log lines:", id, len(lines)-from, len(lines))
	for _, ln := range lines[from:] {
		t.Log("    " + ln)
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

// StartPD brings up a PD cluster of n nodes.
//
// PD peers dial each other directly rather than through the link proxy: the
// nemesis breaks the storage cluster, and a PD that failed over at the same
// time would make every result ambiguous. PD failover has its own gate in
// test/cluster.
func StartPD(t *testing.T, n int) *Supervisor { return StartPDFor(t, n, 3) }

// StartPDFor is StartPD for a PD that will serve a storage cluster of
// stores nodes, which is the voter count its replica policy keeps.
func StartPDFor(t *testing.T, n, stores int) *Supervisor {
	t.Helper()
	s := &Supervisor{
		storeCount: stores,
		bin:        BuildDaemon(t),
		specs:      map[uint64]NodeSpec{},
		procs:      map[uint64]*exec.Cmd{},
		expected:   map[*exec.Cmd]bool{},
		done:       map[*exec.Cmd]chan struct{}{},
		dir:        t.TempDir(),
		role:       "pd",
		cfgFlag:    "--pd-config",
	}
	for i := 1; i <= n; i++ {
		id := uint64(i)
		s.ids = append(s.ids, id)
		s.specs[id] = s.makeSpec(t, id)
	}
	for _, id := range s.ids {
		s.writePDConfig(t, id)
	}
	for _, id := range s.ids {
		s.spawn(t, id)
	}
	t.Cleanup(s.StopAll)
	s.keepLogsOnFailure(t)
	return s
}

func (s *Supervisor) writePDConfig(t *testing.T, id uint64) {
	t.Helper()
	peers := map[string]string{}
	for _, v := range s.ids {
		peers[strconv.FormatUint(v, 10)] = s.specs[v].BindAddr
	}
	cfg := map[string]any{
		"node_id":  id,
		"addr":     s.specs[id].BindAddr,
		"peers":    peers,
		"raft_dir": filepath.Join(s.specs[id].Dir, "raft"),
		"tick_ms":  20,
		// Sizing policies OFF. Every partition here is kilobytes and
		// adjacent to its neighbour; with the merge policy on, PD folds
		// the two bootstrap partitions into one before the first
		// transfer, and the run exercises 1PC only. Splits and merges
		// under load come from the nemesis, by request.
		"split_size": 0,
		"merge_size": 0,
		// Every node a voter of every partition, as bootstrapped. With
		// the spec's 3 the replica policy trims the six down as soon as
		// its operators reach the leaders, and the seeding write races
		// three membership changes per partition.
		"replicas": s.storeCount,
		// A store silent for 15 s is down and its replicas are rebuilt
		// elsewhere, so the nemesis's replace fault is repaired within the
		// run rather than after half an hour. A killed or paused node is
		// back within a period, well inside it. Its id is retired only
		// after the default half hour more: never within a run.
		"store_down_after": "15s",
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.configPath(id), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// Partitions is how many partitions each node hosts. Storage clusters get
// two; PD is its own single group and never uses this.
func (s *Supervisor) partitions() int {
	if s.parts < 1 {
		return 1
	}
	return s.parts
}

// AddrList is the comma-separated peer list a --pd flag wants.
func (s *Supervisor) AddrList() string {
	parts := make([]string, 0, len(s.ids))
	for _, id := range s.AllIDs() {
		parts = append(parts, s.specs[id].BindAddr)
	}
	return strings.Join(parts, ",")
}

// DataDir is where a node's data store lives, for the post-run digest.
func (s *Supervisor) DataDir(id uint64) string {
	return filepath.Join(s.specs[id].Dir, "data")
}

// Dir is a node's working directory.
func (s *Supervisor) Dir(id uint64) string { return s.specs[id].Dir }

// ConfigPath is a node's config file, for a worker that joins as that node.
func (s *Supervisor) ConfigPath(id uint64) string { return s.configPath(id) }

// faultMarkers are the lines worth pulling out of a 30-minute log.
//
// The tail alone is not enough. A node that lost a Raft group at minute
// three keeps emitting election traffic for the next twenty-seven, so the
// thing that actually explains the failure is long gone from the end of the
// file by the time anything reads it.
var faultMarkers = []string{
	"worker: snapshot:",              // the final balance read failed, and why
	"worker: transfer:",              // a transfer failed in a way the worker reported
	"apply index",                    // raftx stopped a group: a fault, not a verdict
	"raftx: partition",               // any group-level failure
	"panic",                          //
	"PD heartbeat",                   // the store lost its control plane
	"no PD could serve",              //
	"is not hosted",                  // a request reached a node that does not hold it
	"outside this partition's range", // a stale route that never corrected
}

// DumpLogs prints what each node's log says, and must be called BEFORE the
// test fails.
//
// t.TempDir removes the whole cluster directory during cleanup, so a run
// that ends with t.Fatalf takes every log with it. That is how a 30-minute
// nemesis run came back red with no evidence at all: the gate failed at the
// final balance read, which happens before dumpAccounts is reached, so
// nothing was printed and nothing survived. A gate that cannot say why it
// failed costs another 30 minutes per guess.
//
// Two passes per node, because the interesting line and the last line are
// rarely the same one: every match on faultMarkers anywhere in the file,
// then the last tail lines for context.
func (s *Supervisor) DumpLogs(t *testing.T, tail int) {
	t.Helper()
	for _, id := range s.ids {
		b, err := os.ReadFile(s.logPath(id))
		if err != nil {
			t.Logf("node %d: no log (%v)", id, err)
			continue
		}
		lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")

		var marked []string
		for i, ln := range lines {
			for _, m := range faultMarkers {
				if strings.Contains(ln, m) {
					marked = append(marked, fmt.Sprintf("    %6d: %s", i+1, ln))
					break
				}
			}
		}
		t.Logf("node %d: %d log lines, %d matching a fault marker", id, len(lines), len(marked))
		// The LAST few, not the first: a run's opening minute is stale-route
		// noise on every node, and a crash at minute nineteen was hidden
		// behind twelve lines of it.
		const maxMarked = 12
		if len(marked) > maxMarked {
			t.Logf("    ... %d earlier", len(marked)-maxMarked)
			marked = marked[len(marked)-maxMarked:]
		}
		for _, ln := range marked {
			t.Log(ln)
		}
		if tail > 0 && len(lines) > 0 {
			from := len(lines) - tail
			if from < 0 {
				from = 0
			}
			t.Logf("  last %d lines:", len(lines)-from)
			for _, ln := range lines[from:] {
				t.Logf("    %s", ln)
			}
		}
	}
}

// DumpGoroutines fetches a full goroutine dump from every live node and
// logs it, and must be called BEFORE the test fails and BEFORE the nodes
// are stopped.
//
// The leaderless-PD blocker is undiagnosable from logs alone: the nodes
// are healthy, the links are up, messages are sent and never arrive. The
// one artifact that settles it is the stack — either a goroutine is parked
// in Group.Step on the group's reqc (the receive path is wedged) or it is
// not. Nodes are spawned with --pprof precisely so this can be read here.
//
// The dump is logged in full rather than summarised: the interesting
// goroutine is not known ahead of time, and a summary that guesses wrong
// costs another 30-minute run.
func (s *Supervisor) DumpGoroutines(t *testing.T) {
	t.Helper()
	cl := &http.Client{Timeout: 10 * time.Second}
	for _, id := range s.Alive() {
		resp, err := cl.Get("http://" + s.specs[id].HTTPAddr + "/debug/pprof/goroutine?debug=2")
		if err != nil {
			t.Logf("node %d: goroutine dump unavailable: %v", id, err)
			continue
		}
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Logf("node %d: reading goroutine dump: %v", id, err)
			continue
		}
		t.Logf("node %d: goroutine dump (%d bytes):\n%s", id, len(b), b)
	}
}

// keepLogsOnFailure copies every node's log out of t.TempDir, which is
// deleted when the test ends, if the test failed and CHAOS_ARTIFACTS names
// a directory: $CHAOS_ARTIFACTS/<test>/<role>-<id>.log. A failed chaos run
// is otherwise diagnosed from the test output alone, and the daemons' own
// logs are where the cause is. CHAOS_KEEP_LOGS=always keeps them from a
// passing run too, to compare against a failing one.
func (s *Supervisor) keepLogsOnFailure(t *testing.T) {
	root := os.Getenv("CHAOS_ARTIFACTS")
	if root == "" {
		return
	}
	// Registered after StopAll, so it runs before it: the copies are taken
	// while the processes may still be writing, which loses at most a few
	// final lines and keeps a hung shutdown from losing them all.
	t.Cleanup(func() {
		if !t.Failed() && os.Getenv("CHAOS_KEEP_LOGS") != "always" {
			return
		}
		dir := filepath.Join(root, strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Logf("chaos: keep logs: %v", err)
			return
		}
		role := "node"
		if s.role == "pd" {
			role = "pd"
		}
		for _, id := range s.ids {
			b, err := os.ReadFile(s.logPath(id))
			if err != nil {
				t.Logf("chaos: keep the log of %s %d: %v", role, id, err)
				continue
			}
			out := filepath.Join(dir, fmt.Sprintf("%s-%d.log", role, id))
			if err := os.WriteFile(out, b, 0o644); err != nil {
				t.Logf("chaos: keep the log of %s %d: %v", role, id, err)
			}
		}
		t.Logf("chaos: %s logs kept in %s", role, dir)
		// CHAOS_KEEP_DATA=1 keeps each node's data directory as well, for a
		// divergence whose cause is in how the store holds a key rather than
		// in what the logs say was applied.
		if role == "node" && os.Getenv("CHAOS_KEEP_DATA") != "" {
			for _, id := range s.ids {
				out := filepath.Join(dir, fmt.Sprintf("data-%d", id))
				if b, err := exec.Command("cp", "-R", s.DataDir(id), out).CombinedOutput(); err != nil {
					t.Logf("chaos: keep the data of node %d: %v: %s", id, err, b)
				}
			}
			t.Logf("chaos: node data kept in %s", dir)
		}
	})
}
