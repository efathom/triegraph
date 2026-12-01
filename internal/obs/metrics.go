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

	// DeltaSubscribersDropped counts SubscribeDeltas streams dropped because
	// the subscriber stopped taking deltas (sampling's send timeout), by
	// stream: "merged" (a trainer) or "node" (a merger reading a peer). A
	// dropped trainer resumes from its watermark, and resyncs if the ring
	// lapped it meanwhile; without the count, a trainer that cannot keep
	// up looks like one that is merely resyncing a lot.
	DeltaSubscribersDropped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "triegraph", Name: "delta_subscribers_dropped_total",
	}, []string{"stream"})

	// GCPauseSeconds is a plain histogram (no labels) so it is always
	// emitted; the label-bearing vecs above only appear once observed,
	// which is the correct Prometheus behavior for empty label sets.
	GCPauseSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "triegraph", Name: "gc_pause_seconds",
		Buckets: prometheus.ExponentialBuckets(0.00001, 4, 12),
	})

	// SSPPR metrics. NFR-6 states a p99 for personalized PageRank, and the
	// push/walk split is what makes a miss diagnosable: the two phases have
	// different fixes, and r_max is the knob that trades between them.
	SSPPRDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "triegraph_ssppr_duration_seconds",
		Help:    "SSPPR phase duration.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 4, 12),
	}, []string{"phase"})

	SSPPRPushEdges = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "triegraph_ssppr_push_edges_total",
		Help: "Out-edges traversed by the SSPPR forward-push phase.",
	})

	SSPPRWalkSteps = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "triegraph_ssppr_walk_steps_total",
		Help: "Random-walk hops taken by the SSPPR Monte Carlo phase.",
	})

	SSPPRRMax = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "triegraph_ssppr_rmax",
		Help: "The r_max threshold chosen by the most recent SSPPR run.",
	})
)

var registerOnce sync.Once

// MustRegister wires the metric surface into the default registry exactly
// once per process (idempotent — safe for tests and main() both calling it).
func MustRegister() {
	registerOnce.Do(func() {
		prometheus.MustRegister(QueryDuration, FragmentFanout, ArenaBytes,
			RaftApplyDuration, LearnerLagTS, GCPauseSeconds,
			RPCDuration, RPCInFlight, RPCDropped, DeltaSubscribersDropped,
			SSPPRDuration, SSPPRPushEdges, SSPPRWalkSteps, SSPPRRMax)
	})
}

// ObserveQuery records one executed query's latency. It is the emission
// call site for QueryDuration: cmd/bench calls it per measured iteration,
// and any future query server should call it per statement rather than
// touching the vec directly, so label discipline stays in one place.
func ObserveQuery(op, space string, d float64) {
	QueryDuration.WithLabelValues(op, space).Observe(d)
}

// ObserveSSPPR records one FORA run's cost. It takes primitives rather than
// an analytics.Result so this package keeps no dependency on an algorithm
// package; the call site does the unpacking.
//
// r_max is a gauge, so it reflects the most recent run only. That is the
// right shape for a threshold whose whole job is to be re-chosen per query,
// but it means a dashboard reading it should pair it with the counters
// rather than treat it as a fleet-wide setting.
func ObserveSSPPR(pushEdges, walkSteps uint64, rmax, pushSeconds, walkSeconds float64) {
	SSPPRPushEdges.Add(float64(pushEdges))
	SSPPRWalkSteps.Add(float64(walkSteps))
	SSPPRRMax.Set(rmax)
	SSPPRDuration.WithLabelValues("push").Observe(pushSeconds)
	SSPPRDuration.WithLabelValues("walk").Observe(walkSeconds)
}
