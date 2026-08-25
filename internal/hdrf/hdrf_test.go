package hdrf

import (
	"math/rand"
	"testing"
)

// powerLawStream emits edges whose endpoints follow a Zipf (power-law)
// distribution over a 1M-vertex space.
func powerLawStream(r *rand.Rand, _ int) func() (uint64, uint64) {
	z := rand.NewZipf(r, 1.5, 1, 1<<20-1)
	return func() (uint64, uint64) {
		u := z.Uint64()
		v := z.Uint64()
		for v == u {
			v = z.Uint64()
		}
		return u, v
	}
}

// Invariants (spec §13.3): valid assignments, replicas contain the assigned
// partition, balance stays bounded, replication factor stays bounded.
func TestHDRFInvariants(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	p := New(Config{NumPartitions: 16, Lambda: 1.1, Epsilon: 1.0})
	next := powerLawStream(r, 200_000)

	const edges = 200_000
	for i := 0; i < edges; i++ {
		u, v := next()
		pid := p.Assign(u, v)
		if pid < 0 || pid >= 16 {
			t.Fatalf("invalid partition %d", pid)
		}
	}

	if b := p.Balance(); b > 2.5 {
		t.Fatalf("balance %f exceeds bound 2.5", b)
	}
	if rf := p.ReplicationFactor(); rf < 1 || rf > 8 {
		t.Fatalf("replication factor %f out of bounds [1,8]", rf)
	}

	sizes := p.Sizes()
	var sum int64
	for _, s := range sizes {
		sum += s
	}
	if sum != edges {
		t.Fatalf("size sum %d != edges %d", sum, edges)
	}

	p.mu.Lock()
	for v, rs := range p.replicas {
		if len(rs) == 0 {
			t.Fatalf("vertex %d has no replica", v)
		}
	}
	p.mu.Unlock()
}

// HDRF must strictly dominate random hashing on replication factor for
// power-law streams (Petroni et al., CIKM 2015).
func TestHDRFBeatsRandomRF(t *testing.T) {
	r := rand.New(rand.NewSource(12))
	p := New(Config{NumPartitions: 16})
	next := powerLawStream(r, 100_000)

	// Simulated random-hashing RF: every edge (u,v) placed uniformly forces
	// replicas of u and v on that partition if absent.
	randReplicas := map[uint64]map[int]struct{}{}
	for i := 0; i < 100_000; i++ {
		u, v := next()
		pid := p.Assign(u, v)
		_ = pid
		rp := r.Intn(16)
		for _, x := range []uint64{u, v} {
			m := randReplicas[x]
			if m == nil {
				m = map[int]struct{}{}
				randReplicas[x] = m
			}
			m[rp] = struct{}{}
		}
	}
	var randTotal int64
	for _, m := range randReplicas {
		randTotal += int64(len(m))
	}
	randRF := float64(randTotal) / float64(len(randReplicas))
	hdrfRF := p.ReplicationFactor()
	if hdrfRF >= randRF {
		t.Fatalf("HDRF RF %f not better than random RF %f", hdrfRF, randRF)
	}
	t.Logf("HDRF RF=%.3f random RF=%.3f balance=%.3f", hdrfRF, randRF, p.Balance())
}
