package obs

import (
	"runtime"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
)

// ObserveQuery is the emission call site for QueryDuration: one observation
// must add one sample to the vec.
func TestObserveQueryEmits(t *testing.T) {
	MustRegister()
	before := testutil.CollectAndCount(QueryDuration, "triegraph_query_duration_seconds")
	ObserveQuery("emit-test-op", "emit-test-space", 0.01)
	after := testutil.CollectAndCount(QueryDuration, "triegraph_query_duration_seconds")
	if after != before+1 {
		t.Fatalf("QueryDuration samples = %d, want %d", after, before+1)
	}
}

// StartGCPoller must turn completed GC cycles into histogram samples: force
// collections while it runs and require the sample count to grow. (A
// label-less histogram is always one series, so series count cannot prove
// anything — read SampleCount instead.)
func TestGCPollerObserves(t *testing.T) {
	MustRegister()
	before := gcSamples(t)
	stop := StartGCPoller(5 * time.Millisecond)
	defer stop()
	deadline := time.Now().Add(5 * time.Second)
	for {
		runtime.GC()
		if got := gcSamples(t); got > before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("GCPauseSeconds samples stuck at %d after forced GCs", before)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func gcSamples(t *testing.T) uint64 {
	t.Helper()
	var m dto.Metric
	if err := GCPauseSeconds.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}

func TestObserveSSPPREmits(t *testing.T) {
	MustRegister()
	ObserveSSPPR(1234, 5678, 2.5e-8, 0.010, 0.040)

	if got := testutil.ToFloat64(SSPPRPushEdges); got < 1234 {
		t.Fatalf("push edges counter = %v, want at least 1234", got)
	}
	if got := testutil.ToFloat64(SSPPRWalkSteps); got < 5678 {
		t.Fatalf("walk steps counter = %v, want at least 5678", got)
	}
	if got := testutil.ToFloat64(SSPPRRMax); got != 2.5e-8 {
		t.Fatalf("r_max gauge = %v, want 2.5e-08", got)
	}
	if got := testutil.CollectAndCount(SSPPRDuration); got != 2 {
		t.Fatalf("duration histogram has %d series, want 2 (push and walk)", got)
	}
}
