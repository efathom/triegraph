package kv

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sort"
	"testing"
)

// The buffer agrees with a map plus a sort, whatever order keys arrive in
// and however often they are rewritten.
func TestAnOpBufferMatchesASortedMap(t *testing.T) {
	b := NewOpBuffer()
	ref := map[string]Op{}
	r := rand.New(rand.NewPCG(7, 7))
	for i := 0; i < 20_000; i++ {
		k := []byte(fmt.Sprintf("%c/%05d", 'a'+r.IntN(4), r.IntN(3000)))
		op := Op{Key: k, Val: []byte{byte(i)}, Delete: r.IntN(5) == 0}
		b.Put(op)
		ref[string(k)] = op
	}
	if b.Len() != len(ref) {
		t.Fatalf("Len = %d, want %d", b.Len(), len(ref))
	}
	for _, prefix := range []string{"", "a/", "c/01", "z"} {
		var want []Op
		for k, op := range ref {
			if bytes.HasPrefix([]byte(k), []byte(prefix)) {
				want = append(want, op)
			}
		}
		sort.Slice(want, func(i, j int) bool { return bytes.Compare(want[i].Key, want[j].Key) < 0 })
		got := b.Range([]byte(prefix))
		if len(got) != len(want) {
			t.Fatalf("Range(%q) = %d ops, want %d", prefix, len(got), len(want))
		}
		for i := range want {
			if !bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Val, want[i].Val) || got[i].Delete != want[i].Delete {
				t.Fatalf("Range(%q)[%d] = %+v, want %+v", prefix, i, got[i], want[i])
			}
		}
	}
	for k, op := range ref {
		got, ok := b.Get([]byte(k))
		if !ok || !bytes.Equal(got.Val, op.Val) {
			t.Fatalf("Get(%q) = %+v %v", k, got, ok)
		}
	}
	if _, ok := b.Get([]byte("nope")); ok {
		t.Fatal("Get of an absent key found something")
	}
	if all := b.All(); len(all) != len(ref) {
		t.Fatalf("All = %d", len(all))
	}
}
