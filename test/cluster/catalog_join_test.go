package clustertest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/pd"
)

const (
	nsLabel = uint8(1)
	nsEType = uint8(2)
	nsProp  = uint8(3)
)

// preC2Store starts one node hosting two partitions with no PD and writes
// the given name rows straight into each partition's catalog, the way a
// store loaded before catalog ids came from PD holds them: written per
// partition, ids allocated locally.
func preC2Store(t *testing.T, names map[uint32][]catalog.Entry) *Cluster {
	t.Helper()
	c := Start(t, 1, 2)
	s := c.Node(1).Store()
	for pid, es := range names {
		if err := s.ApplyOps(catalog.EntryOps(pid, es)); err != nil {
			t.Fatal(err)
		}
		if err := catalog.Refresh(s, pid); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func registry(t *testing.T, c *pd.Client) []pd.Name {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	names, err := c.Names(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func registered(names []pd.Name, ns uint8, name string) (uint16, bool) {
	for _, n := range names {
		if n.NS == ns && n.Name == name {
			return n.ID, true
		}
	}
	return 0, false
}

// Review focus 1: a store loaded before ids came from PD joins a cluster.
// Its names must reach PD at the ids its rows already carry -- otherwise
// PD hands those ids to other names, and every row using one reads as
// that other name on every other partition.
func TestExistingNamesRegisterAtTheirIDs(t *testing.T) {
	c := preC2Store(t, map[uint32][]catalog.Entry{
		1: {
			{NS: nsLabel, ID: 1, Name: "Person"},
			{NS: nsProp, ID: 1, Name: "name"},
			{NS: nsProp, ID: 2, Name: "age"},
		},
		2: {
			{NS: nsLabel, ID: 1, Name: "Person"},
			{NS: nsProp, ID: 1, Name: "name"},
			{NS: nsEType, ID: 1, Name: "KNOWS"},
		},
	})
	p := StartPD(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Another store got there first with the same name at the same id:
	// that is agreement, not a clash.
	if id, err := p.Client().RegisterName(ctx, nsLabel, "Person", 1); err != nil || id != 1 {
		t.Fatalf("pre-register Person: id %d, err %v", id, err)
	}

	if err := c.Node(1).StartPDLink(ctx, p.Client(), time.Hour); err != nil {
		t.Fatalf("StartPDLink: %v", err)
	}

	names := registry(t, p.Client())
	for _, want := range []pd.Name{
		{NS: nsLabel, Name: "Person", ID: 1},
		{NS: nsProp, Name: "name", ID: 1},
		{NS: nsProp, Name: "age", ID: 2},
		{NS: nsEType, Name: "KNOWS", ID: 1},
	} {
		if id, ok := registered(names, want.NS, want.Name); !ok || id != want.ID {
			t.Errorf("PD has ns %d %q at %d (registered %v), want %d", want.NS, want.Name, id, ok, want.ID)
		}
	}

	// A new name now gets an id no existing row uses.
	cat, err := catalog.Open(c.Node(1).Store(), 2)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := cat.EnsureProp("fresh")
	if err != nil {
		t.Fatal(err)
	}
	if fresh == 1 || fresh == 2 {
		t.Errorf("a new property got id %d, which the store's rows already use", fresh)
	}
}

// A store whose names disagree -- with PD, or between its own partitions --
// must not start serving under either reading: rows hold ids, so picking
// one silently changes what the others mean.
func TestDivergedCatalogsRefuseToStart(t *testing.T) {
	type pre struct {
		ns   uint8
		name string
		id   uint16
	}
	for _, tc := range []struct {
		what  string
		names map[uint32][]catalog.Entry
		pd    []pre // registered in PD before the node links
		want  []string
		// unregistered must not be in PD afterwards: the refusal comes
		// before anything is registered, not halfway through.
		unregistered []pre
	}{
		{
			what:  "PD has the name at another id",
			names: map[uint32][]catalog.Entry{1: {{NS: nsLabel, ID: 2, Name: "Person"}}},
			pd:    []pre{{nsLabel, "Person", 1}},
			want:  []string{"partition 1", "ns 1", `"Person"`, "local id 2", "PD id 1"},
		},
		{
			what:         "PD has the id under another name",
			names:        map[uint32][]catalog.Entry{2: {{NS: nsLabel, ID: 1, Name: "Person"}}},
			pd:           []pre{{nsLabel, "Company", 1}},
			want:         []string{"partition 2", "ns 1", `"Person"`, "local id 1", `PD id 1 is "Company"`},
			unregistered: []pre{{ns: nsLabel, name: "Person"}},
		},
		{
			what: "two partitions give one name two ids",
			names: map[uint32][]catalog.Entry{
				1: {{NS: nsProp, ID: 1, Name: "age"}},
				2: {{NS: nsProp, ID: 2, Name: "age"}},
			},
			want:         []string{"partition 1", "partition 2", "ns 3", `"age"`},
			unregistered: []pre{{ns: nsProp, name: "age"}},
		},
		{
			what: "two partitions give one id two names",
			names: map[uint32][]catalog.Entry{
				1: {{NS: nsEType, ID: 1, Name: "KNOWS"}},
				2: {{NS: nsEType, ID: 1, Name: "LIKES"}},
			},
			want:         []string{"partition 1", "partition 2", "ns 2", "id 1", `"KNOWS"`, `"LIKES"`},
			unregistered: []pre{{ns: nsEType, name: "KNOWS"}, {ns: nsEType, name: "LIKES"}},
		},
	} {
		t.Run(tc.what, func(t *testing.T) {
			c := preC2Store(t, tc.names)
			p := StartPD(t, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			for _, r := range tc.pd {
				if id, err := p.Client().RegisterName(ctx, r.ns, r.name, r.id); err != nil || id != r.id {
					t.Fatalf("pre-register %q: id %d, err %v", r.name, id, err)
				}
			}

			err := c.Node(1).StartPDLink(ctx, p.Client(), time.Hour)
			if !errors.Is(err, cluster.ErrCatalogDiverged) {
				t.Fatalf("StartPDLink = %v, want ErrCatalogDiverged", err)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not say %s", err, w)
				}
			}
			names := registry(t, p.Client())
			for _, u := range tc.unregistered {
				if id, ok := registered(names, u.ns, u.name); ok {
					t.Errorf("refused, but ns %d %q was registered in PD at %d", u.ns, u.name, id)
				}
			}
			// Not linked: the node still refuses new names rather than
			// taking them from PD alongside rows PD disagrees with.
			cat, err := catalog.Open(c.Node(1).Store(), 1)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := cat.EnsureLabel("New"); !errors.Is(err, cluster.ErrNotLinked) {
				t.Errorf("EnsureLabel after a refused link = %v, want ErrNotLinked", err)
			}
		})
	}
}

// PD being down when a node starts must not end the node: it hosts Raft
// replicas of every partition it holds, and exiting would cost quorum on
// PD liveness alone. Linking waits -- unlinked, refusing new names -- until
// PD answers, and then links.
func TestLinkingWaitsForPDAndStaysUnlinkedMeanwhile(t *testing.T) {
	c := preC2Store(t, map[uint32][]catalog.Entry{
		1: {{NS: nsLabel, ID: 1, Name: "Person"}},
	})
	p := StartPD(t, 1)
	p.Kill(1)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Node(1).StartPDLink(ctx, p.Client(), time.Hour) }()

	select {
	case err := <-done:
		t.Fatalf("StartPDLink returned %v with PD down, want it to wait", err)
	case <-time.After(3 * time.Second):
	}
	cat, err := catalog.Open(c.Node(1).Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.EnsureLabel("New"); !errors.Is(err, cluster.ErrNotLinked) {
		t.Errorf("EnsureLabel while waiting for PD = %v, want ErrNotLinked", err)
	}

	p.Restart(t, 1)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StartPDLink after PD came back: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("StartPDLink never linked after PD came back")
	}
	if id, ok := registered(registry(t, p.Client()), nsLabel, "Person"); !ok || id != 1 {
		t.Errorf("PD has Person at %d (registered %v), want 1", id, ok)
	}
	if id, err := cat.EnsureLabel("New"); err != nil || id == 1 {
		t.Errorf("EnsureLabel after linking = %d, %v; want a fresh id", id, err)
	}
}

// A cancelled link (the daemon told to stop while PD is down) returns the
// context's error and leaves the node unlinked.
func TestACancelledLinkLeavesTheNodeUnlinked(t *testing.T) {
	c := preC2Store(t, nil)
	p := StartPD(t, 1)
	p.Kill(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if err := c.Node(1).StartPDLink(ctx, p.Client(), time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("StartPDLink with PD down and a 2s context = %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 15*time.Second {
		t.Errorf("StartPDLink took %v to notice its context ended", d)
	}
	cat, err := catalog.Open(c.Node(1).Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.EnsureLabel("New"); !errors.Is(err, cluster.ErrNotLinked) {
		t.Errorf("EnsureLabel after a cancelled link = %v, want ErrNotLinked", err)
	}
}
