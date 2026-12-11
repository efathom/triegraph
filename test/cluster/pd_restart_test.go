package clustertest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"triegraph/internal/pd"
)

// pdHolds reports whether every PD replica's own state has the store and
// the watermark.
func pdHolds(p *PDCluster, store uint64, watermark int64) bool {
	for _, n := range p.nodes {
		if _, ok := n.State().Directory().Stores[store]; !ok || n.State().Watermark() < watermark {
			return false
		}
	}
	return true
}

// proposePD runs a PD command on whichever replica leads.
func proposePD(t *testing.T, p *PDCluster, cmd []byte) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; {
		err := pd.ErrNotLeader
		if n := p.Node(p.LeaderID()); n != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = n.Propose(ctx, cmd)
			cancel()
		}
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Error(err)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// PD's state is in memory, so a replica that restarts rebuilds it from its
// snapshot and its log -- and one that was down past what the log keeps is
// sent a snapshot. A group's recorded applied index says what the state
// machine had, not what it has: starting from there left a restarted PD
// with no directory, no names and no timestamp watermark.
func TestPDKeepsItsStateAcrossRestarts(t *testing.T) {
	p := StartPD(t, 3)
	const watermark = int64(1) << 50
	far, _ := pd.EncodeSetWatermark(watermark)
	store := func(id uint64) []byte {
		b, err := pd.EncodePutStore(&pd.Store{ID: id, Addr: fmt.Sprint("s", id)})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	restartAll := func() {
		for id := uint64(1); id <= 3; id++ {
			p.Kill(id)
		}
		for id := uint64(1); id <= 3; id++ {
			p.open(t, id)
		}
	}
	proposePD(t, p, store(7))
	proposePD(t, p, far)
	Eventually(t, "every replica to apply", func() bool { return pdHolds(p, 7, watermark) })
	restartAll()
	Eventually(t, "every replica to rebuild from its log", func() bool { return pdHolds(p, 7, watermark) })

	// Past a snapshot, with one replica down.
	Eventually(t, "PD to elect", func() bool { return p.LeaderID() != 0 })
	down := p.LeaderID()%3 + 1
	p.Kill(down)
	near, _ := pd.EncodeSetWatermark(1)
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 135 { // 8640 in all; production snapshots at 8192
				proposePD(t, p, near)
			}
		}()
	}
	wg.Wait()
	proposePD(t, p, store(8))
	restartAll()
	Eventually(t, "every replica to rebuild from its snapshot", func() bool { return pdHolds(p, 8, watermark) })
}
