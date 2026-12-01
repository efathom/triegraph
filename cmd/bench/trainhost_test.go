package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"triegraph/internal/ogb"
	"triegraph/internal/rpc"
	"triegraph/internal/server"
)

// The fixture products store (internal/ogb/testdata), loaded the way the
// gate loads products, then served: a sample reads its rows, and every
// churn write the host logs arrives on the delta stream with the logged ts
// and row.
func TestTrainHostServesSamplesAndLogsChurnAsItsDeltas(t *testing.T) {
	data := t.TempDir()
	n, err := server.Open(server.Options{Dir: data, PID: 1, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ogb.Load("../../internal/ogb/testdata", n, ogb.Options{BatchSize: 4}); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	h, err := openTrainHost(trainHostConfig{DataDir: data, RaftDir: t.TempDir(), PDDir: t.TempDir(),
		Listen: "127.0.0.1:0", CloseInterval: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	conn, err := grpc.NewClient(h.Addr, append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	cl := rpc.NewSamplingClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if _, err := cl.RefreshSnapshot(ctx, &rpc.RefreshRequest{PartitionId: 1}); err != nil {
		t.Fatal(err)
	}
	st, err := cl.SampleNeighbors(ctx, &rpc.SampleRequest{Seeds: []uint64{1, 2}, Fanout: []uint32{2},
		FeatureGroups: []string{ogb.PropEmb}, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Recv(); err != nil {
		t.Fatalf("sample: %v", err)
	}

	sub, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{FeatureGroups: []string{ogb.PropEmb}})
	if err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	cctx, ccancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	if err := h.churn(cctx, 20, 7, 3, nil, &logged); err != nil {
		t.Fatal(err)
	}
	ccancel()
	type write struct {
		ts   uint64
		hash string
	}
	var want []write
	sc := bufio.NewScanner(&logged)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		ts, _ := strconv.ParseUint(f[1], 10, 64)
		want = append(want, write{ts, f[2]})
	}
	if len(want) < 5 {
		t.Fatalf("churn logged %d writes in 1.5 s at 20/s", len(want))
	}
	var got []write
	for len(got) < len(want) {
		d, err := sub.Recv()
		if err != nil {
			t.Fatalf("after %d of %d writes: %v", len(got), len(want), err)
		}
		for _, f := range d.GetFeatures() {
			for i := 0; i < len(f.GetVids())/8; i++ {
				row := make([]float32, f.GetDims())
				for j := range row {
					off := 4 * (i*int(f.GetDims()) + j)
					row[j] = math.Float32frombits(binary.LittleEndian.Uint32(f.GetRows()[off:]))
				}
				got = append(got, write{d.GetTs(), rowHash(row)})
			}
		}
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("write %d: delta %+v, logged %+v", i, got[i], want[i])
		}
	}
}

func TestChurnPicksOnlyFromTheGivenVidsWhenThereAreAny(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	set := []uint64{5, 9, 12}
	for i := 0; i < 100; i++ {
		if v := pickVID(r, 1000, set); v != 5 && v != 9 && v != 12 {
			t.Fatalf("picked %d outside %v", v, set)
		}
		if v := pickVID(r, 3, nil); v < 1 || v > 3 {
			t.Fatalf("picked %d outside [1,3]", v)
		}
	}
}

func TestChurnSeedIsFreshPerRunUnlessGiven(t *testing.T) {
	if churnSeed(42) != 42 {
		t.Fatal("an explicit seed was not used")
	}
	a := churnSeed(0)
	time.Sleep(time.Millisecond)
	if b := churnSeed(0); a == b || a == 0 {
		t.Fatalf("seed 0 gave %d then %d; want fresh, non-zero seeds", a, b)
	}
}

func TestChurnRidesThroughAFailedWrite(t *testing.T) {
	h := &trainHost{}
	calls := 0
	h.write = func(ctx context.Context, vid uint64, row []float32) (uint64, error) {
		calls++
		if calls == 2 {
			return 0, errors.New("pd: no PD could serve the request")
		}
		return uint64(100 + calls), nil
	}
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := h.churn(ctx, 50, 1, 10, nil, &out); err != nil {
		t.Fatalf("churn stopped on a failed write: %v", err)
	}
	if lines := strings.Count(out.String(), "\n"); lines != calls-1 || calls < 4 {
		t.Fatalf("%d writes, %d logged; want every successful write logged", calls, lines)
	}
}
