// Package obs is the observability substrate (spec §13, plan §9.2): the
// Prometheus metric surface, the pprof mux, and the OTel tracer init. It is
// the M0-4 walking skeleton — every later component registers against this
// package instead of owning registries.
package obs

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	QueryDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "query_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.0001, 4, 12),
	}, []string{"op", "space"})

	FragmentFanout = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "fragment_fanout",
		Buckets: prometheus.ExponentialBuckets(1, 2, 16),
	}, []string{"space"})

	ArenaBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "triegraph", Name: "arena_bytes",
	}, []string{"tier"})

	// Partition-labeled vecs (spec §13.1): cardinality is bounded by the
	// number of partitions a single node hosts, which is small relative to
	// cluster-wide partition counts — safe to export per-node as-is.
	RaftApplyDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "raft_apply_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	}, []string{"partition"})

	LearnerLagTS = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "triegraph", Name: "learner_lag_ts",
	}, []string{"partition"})

	// GCPauseSeconds is a plain histogram (no labels) so it is always
	// emitted; the label-bearing vecs above only appear once observed,
	// which is the correct Prometheus behavior for empty label sets.
	GCPauseSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "gc_pause_seconds",
		Buckets: prometheus.ExponentialBuckets(0.00001, 4, 12),
	})
)

var registerOnce sync.Once

// MustRegister wires the metric surface into the default registry exactly
// once per process (idempotent — safe for tests and main() both calling it).
func MustRegister() {
	registerOnce.Do(func() {
		prometheus.MustRegister(QueryDuration, FragmentFanout, ArenaBytes,
			RaftApplyDuration, LearnerLagTS, GCPauseSeconds)
	})
}
