// Package snbgen generates an LDBC-SNB-shaped dataset in the CSV layout
// internal/ldbc reads.
//
// It is NOT LDBC datagen. LDBC simulates a social network: correlated
// attributes, a friendship graph grown from clustered interests, person
// counts that scale mildly sublinearly with the scale factor. This
// reproduces the shape the storage engine sees -- file set, label
// cardinalities, degree skew, temporal ordering, byte volume -- and
// nothing about why. Numbers measured on it are a synthetic stand-in for
// the LDBC gate, never the gate itself.
package snbgen

import (
	"math"
	"math/rand/v2"
	"time"
)

// Kind is an entity type. The order fixes each file's PCG stream id, so
// inserting a Kind in the middle changes every dataset; append instead.
type Kind int

const (
	Person Kind = iota
	Forum
	Post
	Comment
	Place
	Tag
	TagClass
	Organisation
	numKinds
)

func (k Kind) String() string {
	return [...]string{"Person", "Forum", "Post", "Comment",
		"Place", "Tag", "TagClass", "Organisation"}[k]
}

// Counts is how many of each entity a scale factor produces.
type Counts [numKinds]int64

// Of returns the entity count for k.
func (c Counts) Of(k Kind) int64 { return c[k] }

// sf1 approximates published LDBC SF1 cardinalities. The scalable four
// multiply by the scale factor; the dimension tables do not.
var sf1 = Counts{
	Person: 11_000, Forum: 90_000, Post: 1_000_000, Comment: 2_000_000,
	Place: 1_460, Tag: 16_080, TagClass: 71, Organisation: 7_955,
}

// scalable marks the entities whose population grows with the network.
// The rest are dimension tables: a bigger network has more people in the
// same set of cities, not more cities. Keeping them fixed is also what
// keeps :Place and :Tag genuinely rare labels, which is what makes the
// planner's rarest-label anchoring observable at scale.
var scalable = [numKinds]bool{Person: true, Forum: true, Post: true, Comment: true}

func counts(scale float64) Counts {
	var out Counts
	for k := Kind(0); k < numKinds; k++ {
		if !scalable[k] {
			out[k] = sf1[k]
			continue
		}
		out[k] = int64(math.Round(float64(sf1[k]) * scale))
		if out[k] < 1 {
			out[k] = 1
		}
	}
	return out
}

// The LDBC simulation window.
var (
	windowStart = time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	windowLen   = time.Date(2013, 1, 1, 0, 0, 0, 0, time.UTC).Sub(windowStart)
)

// jitterSlots bounds the offset creationDate applies, in units of the
// average spacing between two consecutive entities of a kind.
//
// It must exceed 1/2, or the jitter can never reorder two adjacent
// entities and dates come out exactly id-ordered -- which would turn
// `ORDER BY creationDate DESC LIMIT 20` into "take the highest ids" and
// hand every measured sort a pre-sorted input. It must also stay small,
// because parentMax pays for it twice as a margin: children below
// 2*jitterSlots*nChild/nParent get no parent at all.
const jitterSlots = 2.0

// creationDate places entity i of n in the window at its own slot, offset
// by up to jitterSlots spacings either way. The bound is what lets
// parentMax prove an ordering between two entity kinds without either
// file consulting the other.
func creationDate(k Kind, i, n int64, seed uint64) time.Time {
	if n < 1 {
		n = 1
	}
	spacing := float64(windowLen) / float64(n)
	// hash -> [-jitterSlots, jitterSlots) spacings.
	u := float64(hash64(seed, uint64(k), uint64(i))>>11) / float64(uint64(1)<<53)
	return windowStart.Add(time.Duration((float64(i) + (u-0.5)*2*jitterSlots) * spacing))
}

// parentMax is the largest parent index of kind P whose date is
// guaranteed earlier than child c's, for every jitter either date can
// take.
//
// date(parent,p) <= L*(p + J)/nP and date(child,c) >= L*(c - J)/nC for
// J = jitterSlots, so it suffices that
//
//	p + J < nP*(c - J)/nC
//
// It returns -1 when no parent qualifies, which is the right answer for
// the first handful of children: they get no reply row at all, rather
// than one pointing at a message from the future.
func parentMax(child, nChild, nParent int64) int64 {
	if nChild < 1 || nParent < 1 {
		return -1
	}
	f := (float64(child) - jitterSlots) / float64(nChild)
	x := f*float64(nParent) - jitterSlots
	pMax := int64(math.Ceil(x)) - 1 // the largest integer strictly below x
	if pMax >= nParent {
		pMax = nParent - 1
	}
	if pMax < 0 {
		return -1
	}
	return pMax
}

// powerLaw draws a bounded-Pareto degree with the given mean. A uniform
// degree distribution would make every adjacency cursor cost the same and
// hide exactly the behaviour NFR-4 exists to expose.
const (
	plAlpha = 2.5  // shape; >2 so the mean converges over a sample
	plCap   = 1000 // truncation, so one draw cannot dominate a file
)

func powerLaw(r *rand.Rand, mean float64) int {
	u := r.Float64()
	if u <= 0 {
		u = math.SmallestNonzeroFloat64
	}
	// Pareto by inversion with xmin 1, whose mean is alpha/(alpha-1);
	// rescale that to the requested mean.
	d := math.Pow(u, -1/plAlpha) * mean * (plAlpha - 1) / plAlpha
	if d > plCap {
		d = plCap
	}
	// Stochastic rounding, so a mean below 1 stays a mean below 1 rather
	// than rounding to zero everywhere.
	n := int(d)
	if r.Float64() < d-float64(n) {
		n++
	}
	return n
}

// hash64 mixes its arguments with splitmix64. It must be process-stable:
// hash/maphash seeds itself randomly per process, which would make every
// dataset -- and so every measurement recorded against one -- impossible
// to reproduce.
func hash64(parts ...uint64) uint64 {
	var x uint64 = 0x9e3779b97f4a7c15
	for _, p := range parts {
		x += p + 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		x = z ^ (z >> 31)
	}
	return x
}
