package kv

import (
	"bytes"
	"math/rand/v2"
)

// OpBuffer holds a transaction's buffered writes in key order: a later
// write to a key replaces the earlier one, and Range answers a prefix with
// a seek and a walk of the matching keys. It is a skiplist, so an insert
// is O(log N) wherever the key falls -- a bulk write buffers in
// O(N log N), where a sorted slice paid a copy of the tail per insert and
// went quadratic.
//
// Not safe for concurrent use; the owner locks.
type OpBuffer struct {
	head  opNode
	level int
	n     int
	rng   *rand.Rand
}

const opMaxLevel = 24 // ample for 4^24 keys at p = 1/4

type opNode struct {
	op   Op
	next [opMaxLevel]*opNode
}

func NewOpBuffer() *OpBuffer {
	return &OpBuffer{level: 1, rng: rand.New(rand.NewPCG(1, 2))}
}

// Len is the number of distinct keys buffered.
func (b *OpBuffer) Len() int { return b.n }

// seek fills prev with, per level, the last node whose key is < key, and
// returns the first node at or after key.
func (b *OpBuffer) seek(key []byte, prev *[opMaxLevel]*opNode) *opNode {
	x := &b.head
	for l := b.level - 1; l >= 0; l-- {
		for x.next[l] != nil && bytes.Compare(x.next[l].op.Key, key) < 0 {
			x = x.next[l]
		}
		if prev != nil {
			prev[l] = x
		}
	}
	return x.next[0]
}

// Put buffers op, replacing any earlier op on its key. The buffer keeps
// op's slices; the caller must not reuse them.
func (b *OpBuffer) Put(op Op) {
	var prev [opMaxLevel]*opNode
	if x := b.seek(op.Key, &prev); x != nil && bytes.Equal(x.op.Key, op.Key) {
		x.op = op
		return
	}
	lvl := 1
	for lvl < opMaxLevel && b.rng.IntN(4) == 0 {
		lvl++
	}
	if lvl > b.level {
		for l := b.level; l < lvl; l++ {
			prev[l] = &b.head
		}
		b.level = lvl
	}
	nd := &opNode{op: op}
	for l := 0; l < lvl; l++ {
		nd.next[l] = prev[l].next[l]
		prev[l].next[l] = nd
	}
	b.n++
}

// Get returns the op buffered on key.
func (b *OpBuffer) Get(key []byte) (Op, bool) {
	if x := b.seek(key, nil); x != nil && bytes.Equal(x.op.Key, key) {
		return x.op, true
	}
	return Op{}, false
}

// Range lists the ops under prefix in key order.
func (b *OpBuffer) Range(prefix []byte) []Op {
	var out []Op
	for x := b.seek(prefix, nil); x != nil && bytes.HasPrefix(x.op.Key, prefix); x = x.next[0] {
		out = append(out, x.op)
	}
	return out
}

// All lists every op in key order.
func (b *OpBuffer) All() []Op {
	out := make([]Op, 0, b.n)
	for x := b.head.next[0]; x != nil; x = x.next[0] {
		out = append(out, x.op)
	}
	return out
}
