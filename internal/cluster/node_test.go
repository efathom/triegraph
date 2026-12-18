package cluster

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"triegraph/internal/kv"
)

var errNoSuchThing = errors.New("cluster: deliberate test failure")

// singleNode brings up a one-partition, one-voter cluster in temp dirs. It
// is a real Node — real Badger, real raft, real gRPC listener — with a
// membership of one, which is enough to exercise the whole write path.
func singleNode(t *testing.T) *Node { return newNode(t, nil) }

// newNode brings up a one-partition, one-voter cluster in temp dirs, with an
// optional tweak to the config.
func newNode(t *testing.T, tweak func(*Config)) *Node {
	t.Helper()
	cfg := Config{
		NodeID:  1,
		Addr:    "127.0.0.1:0",
		Peers:   map[uint64]string{1: "127.0.0.1:0"},
		RaftDir: t.TempDir(),
		DataDir: t.TempDir(),
		Partitions: map[uint32]Partition{
			1: {Voters: []uint64{1}},
		},
		TickMS: 5,
		// Explicit: what every test using this helper was written
		// against. A one-partition directory is managed by default.
		ManagedStore: StoreMode(false),
	}
	if tweak != nil {
		tweak(&cfg)
	}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.Campaign(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool { return n.LeaderID(1) == 1 })
	return n
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// The write path end to end: the closure runs once, its effects replicate,
// and the data is readable afterwards.
func TestWriteIsReadableAfterItReturns(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var vid uint64
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		v, err := x.NextVertexID(1)
		if err != nil {
			return err
		}
		vid = v
		return x.CreateVertex(1, v, []uint16{7})
	}); err != nil {
		t.Fatal(err)
	}
	if vid == 0 {
		t.Fatal("the closure did not run")
	}

	// No wait: Write returned, so the batch is applied.
	if err := n.Read(1, func(x *kv.Txn) error {
		ok, err := x.VertexExists(1, vid)
		if err != nil {
			return err
		}
		if !ok {
			t.Errorf("vertex %d is not readable after Write returned", vid)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The closure must run EXACTLY once. Running it per replica is the bug this
// whole design exists to prevent — each replica would allocate its own
// vertex ids from its own counter.
func TestWriteRunsTheClosureOnce(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runs := 0
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		runs++
		return x.Set([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Errorf("the write closure ran %d times, want exactly 1", runs)
	}
}

// A closure that fails must not replicate anything.
func TestWriteDoesNotReplicateAFailedClosure(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.Set([]byte("ghost"), []byte("v")); err != nil {
			return err
		}
		return errNoSuchThing
	}); err == nil {
		t.Fatal("Write returned nil for a failing closure")
	}
	if err := n.Read(1, func(x *kv.Txn) error {
		if _, err := x.Get([]byte("ghost")); err == nil {
			t.Error("a failed closure's write was committed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The applied index has to advance in kvdb, or a restart replays the log
// from the beginning.
func TestAppliedIndexAdvancesInTheDataStore(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	before := n.appliedIndex(1)
	for i := 0; i < 3; i++ {
		if err := n.Write(ctx, 1, func(x *kv.Txn) error {
			return x.Set([]byte{byte(i)}, []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if after := n.appliedIndex(1); after <= before {
		t.Errorf("applied index went %d -> %d; it must advance with writes", before, after)
	}
}

// A write to a partition this node does not host is a routing bug, and must
// say so rather than hanging or writing to the wrong keyspace.
func TestWriteToAnUnhostedPartitionFails(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := n.Write(ctx, 99, func(x *kv.Txn) error { return nil }); err == nil {
		t.Error("a write to an unhosted partition was accepted")
	}
}

// Config validation catches the topology mistakes that would otherwise show
// up as a node that starts and then never elects.
func TestConfigValidation(t *testing.T) {
	base := func() Config {
		return Config{
			NodeID: 1, Addr: "127.0.0.1:1", Peers: map[uint64]string{1: "127.0.0.1:1"},
			RaftDir: "/tmp/r", DataDir: "/tmp/d",
			Partitions: map[uint32]Partition{1: {Voters: []uint64{1}}},
		}
	}
	for name, mangle := range map[string]func(*Config){
		"zero node id":             func(c *Config) { c.NodeID = 0 },
		"no address for self":      func(c *Config) { c.Peers = map[uint64]string{2: "x"} },
		"voter not in topology":    func(c *Config) { c.Partitions[1] = Partition{Voters: []uint64{1, 5}} },
		"partition with no voters": func(c *Config) { c.Partitions[1] = Partition{} },
		"same dir for both stores": func(c *Config) { c.DataDir = c.RaftDir },
		"negative copy bandwidth":  func(c *Config) { c.SnapshotBytesPerSec = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			c := base()
			mangle(&c)
			if err := c.Validate(); err == nil {
				t.Errorf("Validate accepted a config with %s", name)
			}
		})
	}
	if err := base().Validate(); err != nil {
		t.Errorf("Validate rejected a good config: %v", err)
	}
	// No partitions is a coordinator-only node: it hosts nothing and
	// forwards every step to a holder. Deliberately accepted; see Validate.
	c := base()
	c.Partitions = nil
	if err := c.Validate(); err != nil {
		t.Errorf("Validate rejected a coordinator-only node: %v", err)
	}
}

// The log-truncation floor must come from the DATA store, because that is
// what recovery replays from. raftdb's own applied index is an upper bound a
// crash can leave above the state machine, and truncating on it alone
// discards entries a restarted node still needs — see
// raftdb.TestGCKeepsEntriesARecoveringNodeMustReplay for what that costs.
func TestGCFloorTracksTheDataStoresAppliedIndex(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Apply something, so the partition's index is past zero and the
	// assertion has content.
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		v, err := x.NextVertexID(1)
		if err != nil {
			return err
		}
		return x.CreateVertex(1, v, []uint16{7})
	}); err != nil {
		t.Fatal(err)
	}

	want, err := n.readAppliedIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	if want == 0 {
		t.Fatal("the data store still reports applied index 0, so this asserts nothing")
	}
	if got := n.appliedFloor(1); got != want {
		t.Errorf("appliedFloor(1) = %d, want the data store's applied index %d", got, want)
	}
}

// An unknown partition must yield a floor of zero, which keeps the whole log
// rather than risking truncation on an index nobody vouched for.
func TestGCFloorForAnUnknownPartitionKeepsEverything(t *testing.T) {
	n := singleNode(t)
	if got := n.appliedFloor(99); got != 0 {
		t.Errorf("appliedFloor(99) = %d, want 0 so nothing is discarded", got)
	}
}

// Close waits for a raft log GC pass that is under way before it closes
// the stores the pass uses: a pass that outlived Close synced a closed
// data store, and Badger panicked on its freed memtable (CI, PR #66).
func TestCloseWaitsForALogGCPass(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	real := syncDataForLogGC
	syncDataForLogGC = func(s *kv.Store) error {
		once.Do(func() {
			close(entered)
			<-release
		})
		return real(s)
	}
	t.Cleanup(func() { syncDataForLogGC = real })
	var released sync.Once
	letGo := func() { released.Do(func() { close(release) }) }
	// Registered before the node's own Close, so it runs after it: a
	// test that fails early still lets the held pass go, and the
	// Cleanup's Close returns.
	t.Cleanup(letGo)
	n := newNode(t, func(c *Config) { c.LogGCInterval = 5 * time.Millisecond })
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no log GC pass reached its sync")
	}
	closed := make(chan error, 1)
	go func() { closed <- n.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) while a log GC pass was still syncing the data store", err)
	case <-time.After(300 * time.Millisecond):
	}
	letGo()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return once the log GC pass ended")
	}
}

// Close waits for a donor retirement whose timer has fired: the
// retirement drops rows and a raft log, and t.Stop does not wait for a
// timer that is already running.
func TestCloseWaitsForADonorRetirement(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	letGo := func() { released.Do(func() { close(release) }) }
	real := retireHook
	retireHook = func(uint32) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	t.Cleanup(func() { retireHook = real })
	t.Cleanup(letGo)
	n := newNode(t, func(c *Config) { c.DonorRetention = time.Millisecond })
	const donor = 99 // no such partition: the retirement has nothing to drop
	n.scheduleRetire(donor)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the retirement timer never fired")
	}
	closed := make(chan error, 1)
	go func() { closed <- n.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) while a donor retirement was still running", err)
	case <-time.After(300 * time.Millisecond):
	}
	letGo()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return once the retirement ended")
	}
}

// A merge applied while the node closes, after Close has stopped the
// retirement timers, arms none: nothing would stop it, and it would fire
// against closed stores.
func TestARetirementIsNotArmedOnceClosing(t *testing.T) {
	n := singleNode(t)
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n.scheduleRetire(99)
	n.mu.Lock()
	armed := len(n.retiring)
	n.mu.Unlock()
	if armed != 0 {
		t.Fatalf("%d retirement timers armed after Close", armed)
	}
}

// A PD link started on a closed node is refused, before it touches a store
// or starts a heartbeat Close will not wait for.
func TestAPDLinkIsRefusedOnceClosed(t *testing.T) {
	n := singleNode(t)
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if err := n.StartPDLink(context.Background(), nil, time.Second); !errors.Is(err, ErrClosing) {
		t.Fatalf("StartPDLink after Close = %v, want ErrClosing", err)
	}
}
