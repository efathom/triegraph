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
	// QueryDuration is emitted per executed query via ObserveQuery. The
	// "space" label is the graph space (spec §13.1); cmd/bench reports
	// space="bench".
	QueryDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "query_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.0001, 4, 12),
	}, []string{"op", "space"})

	// FragmentFanout is NOT EMITTED YET — no call site exists. It is
	// declared so the spec §13.1 surface stays visible, but no dashboard
	// should treat it as live data until internal/pie observes it.
	FragmentFanout = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "fragment_fanout",
		Buckets: prometheus.ExponentialBuckets(1, 2, 16),
	}, []string{"space"})

	// ArenaBytes is NOT EMITTED YET — no call site exists. Owner-to-be:
	// internal/arena reporting its tier residency.
	ArenaBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "triegraph", Name: "arena_bytes",
	}, []string{"tier"})

	// Partition-labeled vecs (spec §13.1): cardinality is bounded by the
	// number of partitions a single node hosts, which is small relative to
	// cluster-wide partition counts — safe to export per-node as-is.
	// RaftApplyDuration and LearnerLagTS are NOT EMITTED YET — no call
	// sites exist. Owner-to-be: internal/raftx observing apply latency and
	// learner lag per partition at apply time.
	RaftApplyDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "raft_apply_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	}, []string{"partition"})

	LearnerLagTS = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "triegraph", Name: "learner_lag_ts",
	}, []string{"partition"})

	// RPC surface (spec §13.1). Labelled by method and gRPC status code;
	// cardinality is bounded by the number of methods this binary serves.
	RPCDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "rpc_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.0001, 4, 12),
	}, []string{"method", "code"})

	RPCInFlight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "triegraph", Name: "rpc_in_flight",
	}, []string{"method"})

	// RPCDropped counts raft messages discarded because a peer's send queue
	// was full. It is the signal that a follower is too far behind to catch
	// up on the hot path, which raft masks by simply retrying — so without
	// this metric a degraded cluster looks identical to a healthy one.
	RPCDropped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "triegraph", Name: "rpc_messages_dropped_total",
	}, []string{"peer"})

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
			RaftApplyDuration, LearnerLagTS, GCPauseSeconds,
			RPCDuration, RPCInFlight, RPCDropped)
	})
}

// ObserveQuery records one executed query's latency. It is the emission
// call site for QueryDuration: cmd/bench calls it per measured iteration,
// and any future query server should call it per statement rather than
// touching the vec directly, so label discipline stays in one place.
func ObserveQuery(op, space string, d float64) {
	QueryDuration.WithLabelValues(op, space).Observe(d)
}
