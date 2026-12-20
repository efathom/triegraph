package main

import (
	"context"
	"net/http"
	"testing"
	"time"

	"triegraph/internal/cluster"
)

// The --pd flag decides which address the client believes each PD node is
// at. Numbering by list position is right only when the operator happened to
// list them in node-id order, and nothing checked that: a transposed list
// produced a client that worked and was permanently wrong about the leader,
// recording the answering node under a neighbour's id so that the remembered
// leader was never the one tried first.
func TestParsePDAddrs(t *testing.T) {
	t.Run("explicit ids win", func(t *testing.T) {
		got, err := parsePDAddrs("3=c:1, 1=a:1 ,2=b:1")
		if err != nil {
			t.Fatal(err)
		}
		want := map[uint64]string{1: "a:1", 2: "b:1", 3: "c:1"}
		if len(got) != len(want) {
			t.Fatalf("parsed %v, want %v", got, want)
		}
		for id, addr := range want {
			if got[id] != addr {
				t.Errorf("node %d = %q, want %q", id, got[id], addr)
			}
		}
	})

	t.Run("bare addresses still number from one", func(t *testing.T) {
		got, err := parsePDAddrs("a:1,b:1")
		if err != nil {
			t.Fatal(err)
		}
		if got[1] != "a:1" || got[2] != "b:1" {
			t.Errorf("parsed %v, want {1:a:1 2:b:1}", got)
		}
	})

	for _, tc := range []struct{ name, in string }{
		{"empty", ""},
		{"empty entry", "a:1,,b:1"},
		{"zero id", "0=a:1"},
		{"non-numeric id", "x=a:1"},
		{"no address", "1="},
		{"duplicate id", "1=a:1,1=b:1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := parsePDAddrs(tc.in); err == nil {
				t.Errorf("parsePDAddrs(%q) = %v, want an error", tc.in, got)
			}
		})
	}
}

// The admin surface comes up before the node links to PD, which can take
// as long as PD is down: /livez answers 200 from the start, so a
// liveness-probing supervisor does not kill a node that is only waiting,
// and /readyz answers 503 until the node is linked and serving.
func TestAdminIsLiveBeforeReady(t *testing.T) {
	a, err := startAdmin("127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	defer a.shutdown()
	get := func(path string) int {
		t.Helper()
		resp, err := http.Get("http://" + a.addr() + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if got := get("/livez"); got != http.StatusOK {
		t.Errorf("/livez before ready = %d, want 200", got)
	}
	if got := get("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz before ready = %d, want 503", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- a.serveUntilSignal(ctx, nil) }()
	deadline := time.Now().Add(5 * time.Second)
	for get("/readyz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("/readyz never became 200 once serving")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := get("/livez"); got != http.StatusOK {
		t.Errorf("/livez after ready = %d, want 200", got)
	}
	// The signal: readiness drops before anything closes, so a load
	// balancer stops sending work to a node that is about to stop.
	cancel()
	<-done
	if got := get("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz after the signal = %d, want 503", got)
	}
}

// The bootstrap names this node at the address it advertises, as its
// heartbeats will; other nodes keep the configuration's.
func TestBootstrapNamesThisNodeAtItsAdvertisedAddress(t *testing.T) {
	cfg := cluster.Config{NodeID: 1, Addr: "0.0.0.0:7001", AdvertiseAddr: "n1:7001",
		Peers: map[uint64]string{1: "0.0.0.0:7001", 2: "n2:7001"}}
	got := map[uint64]string{}
	for _, s := range bootstrapFromConfig(cfg).GetStores() {
		got[s.GetId()] = s.GetAddr()
	}
	if got[1] != "n1:7001" || got[2] != "n2:7001" {
		t.Errorf("bootstrap stores = %v, want 1 at n1:7001 and 2 at n2:7001", got)
	}
}
