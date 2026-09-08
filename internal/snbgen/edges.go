package snbgen

import (
	"math"
	"math/rand/v2"
)

// edgeSpec is one emitted relationship file.
//
// emit maps a source row index to its endpoints through a yield callback
// rather than a return value, so one row can produce a fan-out (KNOWS),
// two rows (a symmetric edge), or none at all (a comment too early to
// have any valid parent). It is a field rather than a method so a test
// can substitute one and prove the range checks bite.
type edgeSpec struct {
	Prefix string
	From   Kind
	To     Kind
	Rows   func(Counts) int64
	emit   func(row int64, c Counts, r *rand.Rand, seed uint64, yield func(from, to int64))
}

// Header is the two id columns, spelled the way internal/ldbc's
// endpointColumns resolves them. Deriving it from From and To rather than
// writing it out means a spec cannot name one label and emit another.
func (s edgeSpec) Header() string {
	return s.From.String() + ".id|" + s.To.String() + ".id"
}

// writeEdgeFile emits every row of one relationship file.
func writeEdgeFile(w *writer, s edgeSpec, c Counts, seed uint64, r *rand.Rand) (int64, error) {
	w.header(s.Header())
	var rows int64
	yield := func(from, to int64) {
		w.num(from)
		w.num(to)
		w.row()
		rows++
	}
	n := s.Rows(c)
	for i := int64(0); i < n; i++ {
		s.emit(i, c, r, seed, yield)
		if w.err != nil {
			return rows, w.err
		}
	}
	return rows, w.err
}

// uniform picks an index in [0,n), or -1 when the range is empty.
func uniform(r *rand.Rand, n int64) int64 {
	if n < 1 {
		return -1
	}
	return r.Int64N(n)
}

// skewExp shapes how hard skewed concentrates. Drawing index n*u^e makes
// the lowest fraction f of ids take f^(1/e) of all draws, so e=2 gives
// the top 1% of vertices 10% of the traffic and e=3 gives them 21%. Two
// is deliberate: it is heavy enough that hot vertices dominate the
// measured joins, and not so heavy that a handful of ids swamp the graph
// and turn a benchmark into a measurement of those ids.
const skewExp = 2

// skewed picks an index in [0,n) biased toward the low end, so a few
// people write most of the messages and receive most of the likes. A
// uniform choice would give every vertex the same in-degree and erase
// the hot-vertex behaviour the cost model exists to handle.
func skewed(r *rand.Rand, n int64) int64 {
	if n < 1 {
		return -1
	}
	v := int64(float64(n) * math.Pow(r.Float64(), skewExp))
	if v >= n {
		v = n - 1
	}
	return v
}

// inRange picks an index in [lo,hi), or -1 when that is empty.
func inRange(r *rand.Rand, lo, hi int64) int64 {
	if hi <= lo {
		return -1
	}
	return lo + r.Int64N(hi-lo)
}

// aCity, aCountry and aContinent index the Place layout vertices.go
// fixed: continents first, then countries, then cities.
func aCity(r *rand.Rand, c Counts) int64 {
	lo, hi := cityRange(c.Of(Place))
	return inRange(r, lo, hi)
}

// anOrg picks a company (even index) or a university (odd), the split
// isUniversity encodes and the loader turns into :Company and
// :University labels.
func anOrg(r *rand.Rand, c Counts, university bool) int64 {
	n := c.Of(Organisation)
	half := n / 2
	if !university {
		half = (n + 1) / 2
	}
	if half < 1 {
		return -1
	}
	j := r.Int64N(half)
	if university {
		return 2*j + 1
	}
	return 2 * j
}

// fanOut yields deg targets drawn by pick, skipping empty ranges.
func fanOut(deg int, pick func() int64, from int64, yield func(int64, int64)) {
	for i := 0; i < deg; i++ {
		if to := pick(); to >= 0 {
			yield(from, to)
		}
	}
}

// perSource is the common shape: one row per source entity, one target.
func perSource(from, to Kind, prefix string, pick func(*rand.Rand, Counts) int64) edgeSpec {
	return edgeSpec{
		Prefix: prefix, From: from, To: to,
		Rows: func(c Counts) int64 { return c.Of(from) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			if t := pick(r, c); t >= 0 {
				yield(row, t)
			}
		},
	}
}

// perTarget is perSource inverted: one row per *target* entity, whose
// source is drawn. LIKES and CONTAINER_OF are naturally counted per
// message, not per person or forum.
func perTarget(from, to Kind, prefix string, mean float64, pick func(*rand.Rand, Counts) int64) edgeSpec {
	return edgeSpec{
		Prefix: prefix, From: from, To: to,
		Rows: func(c Counts) int64 { return c.Of(to) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			for i := 0; i < powerLaw(r, mean); i++ {
				if f := pick(r, c); f >= 0 {
					yield(f, row)
				}
			}
		},
	}
}

// replyOf wires a comment to a strictly earlier parent. half selects
// which comments this file claims (0 replies to Posts, 1 to Comments), so
// the two files partition the comments rather than double-counting them.
func replyOf(to Kind, prefix string, half int64) edgeSpec {
	return edgeSpec{
		Prefix: prefix, From: Comment, To: to,
		Rows: func(c Counts) int64 { return c.Of(Comment) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			if row%2 != half {
				return
			}
			pMax := parentMax(row, c.Of(Comment), c.Of(to))
			if pMax < 0 {
				return
			}
			yield(row, r.Int64N(pMax+1))
		},
	}
}

// edgeSpecs is one entry per relationship file internal/ldbc reads. A
// missing entry is a label that loads empty and a bench query that
// returns nothing.
var edgeSpecs = []edgeSpec{
	{
		// KNOWS is emitted in both directions, as LDBC's CSV does: a
		// one-directional friendship graph would make the triangle query
		// count a different thing.
		//
		// Targets are drawn skewed, not uniformly. A person's degree is
		// their own draws plus everyone else's incoming ones, and uniform
		// incoming draws are Poisson -- which washed the outgoing power
		// law out entirely, leaving a loaded p99/p50 of 2.2 where the
		// sampler alone gives 5. Preferential attachment on the target
		// side is also the more faithful model.
		Prefix: "person_knows_person_0_0", From: Person, To: Person,
		Rows: func(c Counts) int64 { return c.Of(Person) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			n := c.Of(Person)
			for i, deg := 0, powerLaw(r, 16); i < deg; i++ {
				f := skewed(r, n)
				if f < 0 || f == row {
					continue
				}
				yield(row, f)
				yield(f, row)
			}
		},
	},
	perTarget(Person, Post, "person_likes_post_0_0", 1.2,
		func(r *rand.Rand, c Counts) int64 { return skewed(r, c.Of(Person)) }),
	perTarget(Person, Comment, "person_likes_comment_0_0", 0.7,
		func(r *rand.Rand, c Counts) int64 { return skewed(r, c.Of(Person)) }),
	perSource(Post, Person, "post_hasCreator_person_0_0",
		func(r *rand.Rand, c Counts) int64 { return skewed(r, c.Of(Person)) }),
	perSource(Comment, Person, "comment_hasCreator_person_0_0",
		func(r *rand.Rand, c Counts) int64 { return skewed(r, c.Of(Person)) }),
	replyOf(Post, "comment_replyOf_post_0_0", 0),
	replyOf(Comment, "comment_replyOf_comment_0_0", 1),
	perTarget(Forum, Post, "forum_containerOf_post_0_0", 1,
		func(r *rand.Rand, c Counts) int64 { return uniform(r, c.Of(Forum)) }),
	{
		Prefix: "forum_hasMember_person_0_0", From: Forum, To: Person,
		Rows: func(c Counts) int64 { return c.Of(Forum) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 18), func() int64 { return uniform(r, c.Of(Person)) }, row, yield)
		},
	},
	perSource(Forum, Person, "forum_hasModerator_person_0_0",
		func(r *rand.Rand, c Counts) int64 { return skewed(r, c.Of(Person)) }),
	{
		Prefix: "forum_hasTag_tag_0_0", From: Forum, To: Tag,
		Rows: func(c Counts) int64 { return c.Of(Forum) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 2.8), func() int64 { return uniform(r, c.Of(Tag)) }, row, yield)
		},
	},
	perSource(Person, Place, "person_isLocatedIn_place_0_0", aCity),
	perSource(Post, Place, "post_isLocatedIn_place_0_0", aCity),
	perSource(Comment, Place, "comment_isLocatedIn_place_0_0", aCity),
	perSource(Organisation, Place, "organisation_isLocatedIn_place_0_0", aCity),
	{
		// Cities sit in countries and countries in continents; continents
		// are the roots and emit nothing.
		Prefix: "place_isPartOf_place_0_0", From: Place, To: Place,
		Rows: func(c Counts) int64 { return c.Of(Place) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			n := c.Of(Place)
			switch placeType(row) {
			case "city":
				lo, hi := countryRange(n)
				if t := inRange(r, lo, hi); t >= 0 {
					yield(row, t)
				}
			case "country":
				lo, hi := continentRange(n)
				if t := inRange(r, lo, hi); t >= 0 {
					yield(row, t)
				}
			}
		},
	},
	{
		Prefix: "person_hasInterest_tag_0_0", From: Person, To: Tag,
		Rows: func(c Counts) int64 { return c.Of(Person) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 4), func() int64 { return uniform(r, c.Of(Tag)) }, row, yield)
		},
	},
	{
		Prefix: "post_hasTag_tag_0_0", From: Post, To: Tag,
		Rows: func(c Counts) int64 { return c.Of(Post) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 0.7), func() int64 { return skewed(r, c.Of(Tag)) }, row, yield)
		},
	},
	{
		Prefix: "comment_hasTag_tag_0_0", From: Comment, To: Tag,
		Rows: func(c Counts) int64 { return c.Of(Comment) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 0.7), func() int64 { return skewed(r, c.Of(Tag)) }, row, yield)
		},
	},
	{
		Prefix: "person_studyAt_organisation_0_0", From: Person, To: Organisation,
		Rows: func(c Counts) int64 { return c.Of(Person) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 0.7), func() int64 { return anOrg(r, c, true) }, row, yield)
		},
	},
	{
		Prefix: "person_workAt_organisation_0_0", From: Person, To: Organisation,
		Rows: func(c Counts) int64 { return c.Of(Person) },
		emit: func(row int64, c Counts, r *rand.Rand, _ uint64, yield func(int64, int64)) {
			fanOut(powerLaw(r, 1.9), func() int64 { return anOrg(r, c, false) }, row, yield)
		},
	},
	perSource(Tag, TagClass, "tag_hasType_tagclass_0_0",
		func(r *rand.Rand, c Counts) int64 { return uniform(r, c.Of(TagClass)) }),
	{
		// A binary tree, so IS_SUBCLASS_OF has a real depth rather than a
		// single flat level.
		Prefix: "tagclass_isSubclassOf_tagclass_0_0", From: TagClass, To: TagClass,
		Rows: func(c Counts) int64 { return c.Of(TagClass) },
		emit: func(row int64, _ Counts, _ *rand.Rand, _ uint64, yield func(int64, int64)) {
			if row > 0 {
				yield(row, (row-1)/2)
			}
		},
	},
}

// edgePrefixes are the emitted relationship file names.
func edgePrefixes() []string {
	out := make([]string, 0, len(edgeSpecs))
	for _, s := range edgeSpecs {
		out = append(out, s.Prefix)
	}
	return out
}
