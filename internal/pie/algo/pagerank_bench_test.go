package algo

import (
	"fmt"
	"testing"

	"triegraph/internal/pie"
)

// ringGraph is a deterministic graph big enough that the residue cutoff
// matters: a ring with chords, so out-degrees vary and residue actually
// spreads rather than marching down a single path.
func ringGraph(n int) (map[uint64][]uint64, []uint64) {
	out := make(map[uint64][]uint64, n)
	verts := make([]uint64, 0, n)
	for i := 0; i < n; i++ {
		v := uint64(i + 1)
		verts = append(verts, v)
		if i == n-1 {
			continue // one dangling vertex
		}
		out[v] = []uint64{uint64(i + 2)}
		if i%3 == 0 {
			out[v] = append(out[v], uint64((i*7)%n+1))
		}
	}
	return out, verts
}

// BenchmarkPageRank measures the push kernel.
//
// KNOW WHAT IT CANNOT SEE. The fragment is in memory, so this benchmark
// never touches the read path -- and the read path is where the cost
// actually was. Profiled here, the run is ~80% map operations; profiled
// against a real store it was 93% scheduler churn from Badger iterator
// opens, and rebuilding the Tier-1 snapshot took a 31,768-vertex run
// from 2 m 2 s to 33.6 s while this benchmark would have reported no
// change at all.
//
// So: use this for the kernel's own arithmetic and allocation, and
// profile a real store for anything else. Reaching for this first cost a
// detour once already.
func BenchmarkPageRank(b *testing.B) {
	for _, n := range []int{1000, 10000, 30000} {
		out, verts := ringGraph(n)
		b.Run(fmt.Sprintf("%d_vertices", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				frag := memFragment(1, out, verts)
				x := pie.NewInProc[float64]([]pie.PartitionID{1})
				r := pie.NewRuntime[float64, PRAgg](
					pie.Options{MaxSupersteps: 5000},
					pie.NewInProcBarrier[PRAgg]([]pie.PartitionID{1}))
				if _, err := r.Run(b.Context(), PageRank{},
					[]pie.FragmentView{frag}, x.For, x.Release); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
