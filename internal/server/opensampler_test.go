package server

import "testing"

// OpenSampler must build a working sampler over a node's live index stack
// and report the edge count r_max needs.
func TestOpenSamplerOverALoadedNode(t *testing.T) {
	n, err := Open(Options{PID: 1, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		a, err := w.Vertex("P", map[string]any{"id": 1})
		if err != nil {
			return err
		}
		b, err := w.Vertex("P", map[string]any{"id": 2})
		if err != nil {
			return err
		}
		if _, err := w.Vertex("P", map[string]any{"id": 3}); err != nil {
			return err
		}
		return w.Edge(a, "K", b)
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	smp, m, err := n.OpenSampler(nil, 0)
	if err != nil {
		t.Fatalf("OpenSampler: %v", err)
	}
	defer smp.Close()
	if m == 0 {
		t.Fatal("edge count = 0 after creating an edge")
	}
	if err := smp.Err(); err != nil {
		t.Fatalf("sampler recorded: %v", err)
	}
}
