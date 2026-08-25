package obs

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMustRegisterIdempotent(t *testing.T) {
	MustRegister()
	MustRegister() // second call must not panic
}

func TestMetricsMuxServesMetricsAndPprof(t *testing.T) {
	MustRegister()
	// Exercise a label-bearing vec so it appears in the scrape.
	QueryDuration.WithLabelValues("exec", "space0").Observe(0.01)
	mux := MetricsMux(MuxOptions{Pprof: true})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	if !strings.Contains(string(body), "triegraph_gc_pause_seconds") {
		t.Fatalf("/metrics body missing our metric surface:\n%s", body)
	}

	req = httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/debug/pprof/ status = %d", rec.Code)
	}
}
