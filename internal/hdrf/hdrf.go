// Package hdrf implements the HDRF streaming vertex-cut partitioner
// (Petroni et al., "HDRF: Stream-Based Partitioning for Power-Law Graphs",
// CIKM 2015) per spec §6.2.
package hdrf

import (
	"math"
	"sync"
)

type Config struct {
	NumPartitions int
	Lambda        float64 // balance aggressiveness (default 1.1)
	Epsilon       float64 // balance denominator guard (default 1.0)
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.Lambda == 0 {
		out.Lambda = 1.1
	}
	if out.Epsilon == 0 {
		out.Epsilon = 1.0
	}
	return out
}

// Partitioner greedily assigns streamed edges to partitions, replicating
// high-degree vertices first while balancing partition sizes.
//
// In production this state lives in sharded off-heap maps on the ingest
// coordinators (spec §6.2); the map-based version here is the reference
// implementation used by property tests and single-coordinator deployments.
type Partitioner struct {
	cfg Config

	mu       sync.Mutex
	deg      map[uint64]uint32 // partial degree observed so far
	replicas map[uint64][]int  // vertex -> partitions holding a stub
	sizes    []int64           // edges per partition
	total    uint64
}

func New(cfg Config) *Partitioner {
	c := cfg.withDefaults()
	return &Partitioner{
		cfg:      c,
		deg:      make(map[uint64]uint32),
		replicas: make(map[uint64][]int),
		sizes:    make([]int64, c.NumPartitions),
	}
}

// Assign routes edge (u,v) to the partition maximizing C_REP + C_BAL,
// then updates the streaming state. Safe for concurrent use (shard by
// edge hash for parallelism in production).
func (p *Partitioner) Assign(u, v uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	du, dv := p.deg[u], p.deg[v]
	maxSize, minSize := p.sizeExtremes()

	best, bestScore := 0, math.Inf(-1)
	for pid := 0; pid < p.cfg.NumPartitions; pid++ {
		score := p.cREP(u, v, du, dv, pid) + p.cBAL(pid, maxSize, minSize)
		if score > bestScore {
			bestScore, best = score, pid
		}
	}

	p.deg[u] = du + 1
	p.deg[v] = dv + 1
	p.replicas[u] = addUnique(p.replicas[u], best)
	p.replicas[v] = addUnique(p.replicas[v], best)
	p.sizes[best]++
	p.total++
	return best
}

// resetDegrees clears the partial-degree map. See Placer.ResetDegrees.
func (p *Partitioner) resetDegrees() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deg = make(map[uint64]uint32)
}

// cREP is the replication bonus: prefer partitions already holding u or v,
// weighted so that the higher-degree endpoint is replicated more willingly.
func (p *Partitioner) cREP(u, v uint64, du, dv uint32, pid int) float64 {
	if du+dv == 0 {
		return 0
	}
	score := 0.0
	if containsInt(p.replicas[u], pid) {
		score += 1 + (1 - float64(du)/float64(du+dv))
	}
	if containsInt(p.replicas[v], pid) {
		score += 1 + (1 - float64(dv)/float64(du+dv))
	}
	return score
}

// cBAL is the load-balance term: favor below-max partitions.
func (p *Partitioner) cBAL(pid int, maxSize, minSize int64) float64 {
	return p.cfg.Lambda *
		float64(maxSize-p.sizes[pid]) / (p.cfg.Epsilon + float64(maxSize-minSize))
}

func (p *Partitioner) sizeExtremes() (maxSize, minSize int64) {
	maxSize, minSize = p.sizes[0], p.sizes[0]
	for _, s := range p.sizes[1:] {
		if s > maxSize {
			maxSize = s
		}
		if s < minSize {
			minSize = s
		}
	}
	return
}

// Balance returns max(partition sizes) / min(partition sizes).
func (p *Partitioner) Balance() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	maxS, minS := p.sizeExtremes()
	if minS == 0 {
		return math.Inf(1)
	}
	return float64(maxS) / float64(minS)
}

// ReplicationFactor returns total vertex replicas / distinct vertices.
func (p *Partitioner) ReplicationFactor() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.replicas) == 0 {
		return 1
	}
	var total int64
	for _, rs := range p.replicas {
		total += int64(len(rs))
	}
	return float64(total) / float64(len(p.replicas))
}

func (p *Partitioner) Sizes() []int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int64(nil), p.sizes...)
}

func containsInt(xs []int, v int) bool {
	for _, x := range xs {
		if x == v {
			return true
		}
	}
	return false
}

func addUnique(xs []int, v int) []int {
	if containsInt(xs, v) {
		return xs
	}
	return append(xs, v)
}
