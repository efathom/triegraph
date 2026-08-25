package obs

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// D6: the exporter switch read TRACEGRAH_OTEL_EXPORTER — a typo of the
// project's own name, repeated in the doc comment so it read as
// intentional. Anyone setting the name they expected got the silent no-op
// tracer with no diagnostic.
func TestTracerReadsCorrectlySpelledEnvVar(t *testing.T) {
	t.Setenv(ExporterEnv, "stdout")
	if ExporterEnv != "TRIEGRAPH_OTEL_EXPORTER" {
		t.Fatalf("ExporterEnv = %q, want TRIEGRAPH_OTEL_EXPORTER", ExporterEnv)
	}
	shutdown := InitTracer("test")
	if shutdown == nil {
		t.Fatal("InitTracer returned no shutdown func")
	}
	t.Cleanup(func() { _ = shutdown(t.Context()) })
	if !strings.Contains(strings.ToLower(os.Getenv(ExporterEnv)), "stdout") {
		t.Fatal("env not set; the test proves nothing")
	}
}

// An unset or unrecognised exporter is the no-op path, and its shutdown is
// safe to call.
func TestTracerDefaultsToNoop(t *testing.T) {
	t.Setenv(ExporterEnv, "")
	shutdown := InitTracer("test")
	if err := shutdown(t.Context()); err != nil {
		t.Errorf("noop shutdown = %v, want nil", err)
	}
}

// D7: pprof was mounted unconditionally, so a default triegraphd exposed
// /debug/pprof/profile — a 30-second CPU block and a heap dump — to anyone
// who could route to it.
func TestPprofIsOptOut(t *testing.T) {
	mux := MetricsMux(MuxOptions{Pprof: false})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("GET /debug/pprof/ with Pprof disabled = %d, want 404", rec.Code)
	}
}

func TestPprofServedWhenEnabled(t *testing.T) {
	mux := MetricsMux(MuxOptions{Pprof: true})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("GET /debug/pprof/ with Pprof enabled = %d, want 200", rec.Code)
	}
}

// /metrics is always served: it is the reason the mux exists.
func TestMetricsAlwaysServed(t *testing.T) {
	MustRegister()
	for _, pprof := range []bool{false, true} {
		mux := MetricsMux(MuxOptions{Pprof: pprof})
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Errorf("pprof=%v: GET /metrics = %d, want 200", pprof, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "triegraph_gc_pause_seconds") {
			t.Errorf("pprof=%v: /metrics is missing the GC histogram", pprof)
		}
	}
}
