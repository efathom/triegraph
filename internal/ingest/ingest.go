package ingest

import (
	"context"
	"fmt"
	"sort"

	"triegraph/internal/exec"
	"triegraph/internal/hdrf"
	"triegraph/internal/kv"
)

// DefaultBatchSize is how many source rows go into one replicated write.
//
// cluster.Node.Write serialises one in-flight write per partition, so the
// batch is the unit of throughput. 1000 keeps a batch's effects well inside
// the 32 MiB replication frame at LDBC's row widths.
const DefaultBatchSize = 1000

// Options configures a load.
type Options struct {
	BatchSize int
	Lambda    float64 // HDRF balance aggressiveness; 0 takes the default
	Epsilon   float64 // HDRF balance guard; 0 takes the default
}

// Report summarises a load.
type Report struct {
	Vertices int64
	Edges    int64
	// CutEdges is how many edges ended up with their endpoints in
	// different partitions. Every one is an ExpandRemote hop that a better
	// placement would not have needed — this model's replication factor.
	CutEdges int64
	// Placement is vertices written per partition.
	Placement map[uint32]int64
}

// Run loads src into dst.
func Run(ctx context.Context, src Source, dst Target, opts Options) (Report, error) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = DefaultBatchSize
	}
	pids := dst.Partitions()
	if len(pids) == 0 {
		return Report{}, fmt.Errorf("ingest: target has no partitions")
	}

	// Pass 1: place. Nothing is written.
	placer := hdrf.NewPlacer(hdrf.PlacerConfig{
		NumPartitions: len(pids), Lambda: opts.Lambda, Epsilon: opts.Epsilon,
	})
	// The placer works in vertex ids, and this pass has only external ids.
	// A dense index over the external ids gives it something to count, and
	// is discarded once the placement is resolved.
	idx := map[ExtID]uint64{}
	next := uint64(0)
	if err := src.Vertices(func(v Vertex) error {
		if _, ok := idx[v.Key]; !ok {
			idx[v.Key] = next
			next++
		}
		return nil
	}); err != nil {
		return Report{}, fmt.Errorf("ingest: planning pass over vertices: %w", err)
	}
	if err := src.Edges(func(e Edge) error {
		u, ok := idx[e.From]
		if !ok {
			return fmt.Errorf("ingest: edge from undeclared vertex %+v", e.From)
		}
		v, ok := idx[e.To]
		if !ok {
			return fmt.Errorf("ingest: edge to undeclared vertex %+v", e.To)
		}
		placer.Observe(u, v)
		return nil
	}); err != nil {
		return Report{}, fmt.Errorf("ingest: planning pass over edges: %w", err)
	}
	place := placer.Placement()

	// Pass 2: write. Vertices first, so an edge always has both ids.
	w := &writer{dst: dst, opts: opts, pids: pids,
		vid: map[ExtID]uint64{}, pid: map[ExtID]uint32{},
		rep: Report{Placement: map[uint32]int64{}}}

	// Isolated vertices — no edges, so the placer never saw them — are
	// spread round-robin rather than failing. An isolated vertex is legal
	// data, and dumping them all in one partition would unbalance a load
	// whose graph happens to have many.
	counts := make([]int, len(pids))
	for _, p := range place {
		counts[p]++
	}
	for _, k := range sortedKeys(idx) {
		p, ok := place[idx[k]]
		if !ok {
			p = leastLoaded(counts)
			counts[p]++
		}
		w.pid[k] = pids[p]
	}
	if err := w.writeVertices(ctx, src); err != nil {
		return w.rep, err
	}
	if err := w.writeEdges(ctx, src); err != nil {
		return w.rep, err
	}
	return w.rep, nil
}

// writer holds the second pass's state: where each vertex went and what id
// it was given.
type writer struct {
	dst  Target
	opts Options
	pids []uint32

	vid map[ExtID]uint64
	pid map[ExtID]uint32
	rep Report
}

// leastLoaded is the index of the emptiest partition, ties to the lowest so
// a load is deterministic.
func leastLoaded(counts []int) int {
	best := 0
	for i, c := range counts {
		if c < counts[best] {
			best = i
		}
	}
	return best
}

// writeVertices allocates an id inside each vertex's partition range and
// writes the stub, its labels, its external-id row and its properties.
func (w *writer) writeVertices(ctx context.Context, src Source) error {
	byPID := map[uint32][]Vertex{}
	if err := src.Vertices(func(v Vertex) error {
		p := w.pid[v.Key]
		byPID[p] = append(byPID[p], v)
		return nil
	}); err != nil {
		return fmt.Errorf("ingest: reading vertices: %w", err)
	}

	for _, pid := range w.pids {
		rows := byPID[pid]
		r, err := w.dst.Range(pid)
		if err != nil {
			return fmt.Errorf("ingest: range of partition %d: %w", pid, err)
		}
		for start := 0; start < len(rows); start += w.opts.BatchSize {
			end := min(start+w.opts.BatchSize, len(rows))
			batch := rows[start:end]
			// Staged, not published: the vid mapping is only valid once
			// the batch has replicated. Writing into w.vid inside the
			// closure persists phantom ids when the propose fails —
			// the next pass then builds edges against vertices that
			// were never stored.
			staged := make(map[ExtID]uint64, len(batch))
			err := w.dst.Write(ctx, pid, func(x *kv.Txn) error {
				for _, v := range batch {
					vid, err := x.NextVertexIDIn(pid, r)
					if err != nil {
						return err
					}
					if err := x.CreateVertex(pid, vid, v.Labels); err != nil {
						return err
					}
					if err := x.PutExtID(pid, v.Key.Label, v.Key.ID, vid); err != nil {
						return err
					}
					for prop, val := range v.Props {
						if err := x.Set(kv.VertexPropKey(pid, vid, prop),
							exec.EncodeValue(val)); err != nil {
							return err
						}
					}
					staged[v.Key] = vid
				}
				return nil
			})
			if err != nil {
				return fmt.Errorf("ingest: writing vertices to partition %d: %w", pid, err)
			}
			for k, vid := range staged {
				w.vid[k] = vid
			}
			w.rep.Vertices += int64(len(batch))
			w.rep.Placement[pid] += int64(len(batch))
		}
	}
	return nil
}

// edgeHalf is one adjacency row: the vertex that owns it, and the other end.
type edgeHalf struct {
	owner uint64
	other uint64
	etype uint16
	out   bool
}

// writeEdges writes each half in the partition that owns it.
//
// The out-row goes with the source, the in-row with the destination — which
// for a crossing edge is two partitions and two batches. SetEdge, which put
// both under one pid, is why this function exists.
func (w *writer) writeEdges(ctx context.Context, src Source) error {
	byPID := map[uint32][]edgeHalf{}

	if err := src.Edges(func(e Edge) error {
		from, ok := w.vid[e.From]
		if !ok {
			return fmt.Errorf("ingest: edge from undeclared vertex %+v", e.From)
		}
		to, ok := w.vid[e.To]
		if !ok {
			return fmt.Errorf("ingest: edge to undeclared vertex %+v", e.To)
		}
		sp, dp := w.pid[e.From], w.pid[e.To]
		byPID[sp] = append(byPID[sp], edgeHalf{owner: from, other: to, etype: e.Type, out: true})
		byPID[dp] = append(byPID[dp], edgeHalf{owner: to, other: from, etype: e.Type})
		w.rep.Edges++
		if sp != dp {
			w.rep.CutEdges++
		}
		return nil
	}); err != nil {
		return err
	}

	for _, pid := range w.pids {
		rows := byPID[pid]
		for start := 0; start < len(rows); start += w.opts.BatchSize {
			end := min(start+w.opts.BatchSize, len(rows))
			batch := rows[start:end]
			err := w.dst.Write(ctx, pid, func(x *kv.Txn) error {
				for _, h := range batch {
					var err error
					if h.out {
						err = x.SetEdgeOut(pid, h.owner, h.etype, h.other, 0, nil)
					} else {
						err = x.SetEdgeIn(pid, h.owner, h.etype, h.other, 0)
					}
					if err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return fmt.Errorf("ingest: writing edges to partition %d: %w", pid, err)
			}
		}
	}
	return nil
}

// sortedKeys orders the external ids so a load is deterministic: the same
// source must produce the same vertex ids twice running, or a re-load
// produces a different graph.
func sortedKeys(m map[ExtID]uint64) []ExtID {
	out := make([]ExtID, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Label != out[j].Label {
			return out[i].Label < out[j].Label
		}
		return out[i].ID < out[j].ID
	})
	return out
}
