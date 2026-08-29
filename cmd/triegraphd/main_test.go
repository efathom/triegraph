package main

import "testing"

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
