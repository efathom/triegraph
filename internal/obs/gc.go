package obs

import (
	"runtime"
	"time"
)

// StartGCPoller is the emission call site for GCPauseSeconds: every tick it
// reads the runtime memory stats and observes each GC pause that completed
// since the previous tick. It returns a stop func; the caller (cmd/triegraphd)
// owns its lifetime.
//
// Polling rather than runtime metrics callbacks keeps this dependency-free:
// a 5s tick against ReadMemStats costs microseconds and cannot block the
// collector.
func StartGCPoller(interval time.Duration) (stop func()) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	done := make(chan struct{})
	var last uint32
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				// PauseNs is a ring of the last 256 pauses; only the ones
				// after `last` are new. NumGC counts cycles, PauseTotalNs
				// the ring's population, so ((n - last) mod 256) new
				// entries sit at the ring's head.
				n := ms.NumGC
				if n == last {
					continue
				}
				fresh := n - last
				if fresh > uint32(len(ms.PauseNs)) {
					fresh = uint32(len(ms.PauseNs))
				}
				for i := uint32(0); i < fresh; i++ {
					idx := (ms.NumGC - 1 - i) % uint32(len(ms.PauseNs))
					GCPauseSeconds.Observe(float64(ms.PauseNs[idx]) / 1e9)
				}
				last = n
			}
		}
	}()
	return func() { close(done) }
}
