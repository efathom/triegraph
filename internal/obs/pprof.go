package obs

import (
	"net/http"
	"net/http/pprof"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MuxOptions selects what the admin mux exposes.
type MuxOptions struct {
	// Pprof mounts /debug/pprof/. It is off by default and gated behind an
	// explicit flag because the handlers are an attack surface, not just a
	// diagnostic: /debug/pprof/profile blocks a CPU profile for 30s (a
	// cheap denial of service) and /debug/pprof/heap discloses memory
	// contents. Enable it deliberately, on an interface you control.
	Pprof bool
}

// MetricsMux returns the admin HTTP mux: Prometheus /metrics always, plus
// the runtime /debug/pprof endpoints when opts.Pprof is set. This is the
// M0-4 gate. Serve it with cmd/triegraphd.
func MetricsMux(opts MuxOptions) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	if opts.Pprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}
