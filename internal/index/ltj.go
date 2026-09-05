package index

import "sort"

// Intersect performs the leapfrog intersection (Veldhuizen, Leapfrog
// Triejoin, ICDT 2014) of the given cursors, calling yield for every key
// present in ALL cursors. Returning false from yield stops early.
//
// Contract: cursors are freshly positioned (first element) and support
// O(log N) Seek. Cost is bounded by the AGM bound of the join up to a
// log factor: O(N_min * log(N_max / N_min)) index operations.
// Intersect does not modify cs: it works on its own ordering of the cursors,
// so a caller may keep the slice to Close them afterwards.
//
// A failed cursor stops the intersection without yielding further: AtEnd
// alone cannot tell exhaustion from failure (see the Cursor contract), so
// every cursor is Err-checked up front and the moved cursor after each
// advance — otherwise a storage error reads back as "no common neighbours"
// and the query returns a short result that looks successful.
func Intersect(cs []Cursor, yield func(k uint64) bool) {
	k := len(cs)
	if k == 0 {
		return
	}
	for _, c := range cs {
		if c == nil || c.AtEnd() {
			return
		}
	}
	if FirstErr(cs) != nil {
		return
	}
	work := make([]Cursor, k)
	copy(work, cs)
	cs = work
	sort.Slice(cs, func(i, j int) bool { return cs[i].Key() < cs[j].Key() })
	for {
		lo, hi := cs[0], cs[k-1]
		if lo.Key() == hi.Key() {
			if !yield(lo.Key()) {
				return
			}
			lo.Next()
		} else {
			// leap: position the laggard at the largest key in play
			lo.Seek(hi.Key())
		}
		if lo.Err() != nil {
			return
		}
		if lo.AtEnd() {
			return
		}
		// Reinsert cs[0] so cs stays sorted by Key (k is tiny: insertion).
		i := 1
		for i < k && cs[i].Key() < lo.Key() {
			i++
		}
		copy(cs[:i-1], cs[1:i])
		cs[i-1] = lo
	}
}

// Collect is Intersect with a collecting yield (test/helper convenience).
func Collect(cs []Cursor) []uint64 {
	var out []uint64
	Intersect(cs, func(k uint64) bool {
		out = append(out, k)
		return true
	})
	return out
}
