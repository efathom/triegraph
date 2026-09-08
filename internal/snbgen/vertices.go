package snbgen

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"triegraph/internal/exec"
)

// Vocabularies. Realistic distributions matter to the engine; realistic
// strings do not, so these are small fixed sets indexed by hash. Nothing
// here may contain a pipe or a newline -- init checks that, because a
// single bad entry would shift a column in every row that drew it.
var (
	firstNames = []string{"Alice", "Bob", "Carol", "Dmitri", "Elena", "Farid",
		"Grace", "Hiroshi", "Ingrid", "Jamal", "Kavya", "Lukas", "Mei",
		"Nadia", "Omar", "Priya", "Quentin", "Rosa", "Sven", "Tariq"}
	lastNames = []string{"Ahmed", "Bianchi", "Costa", "Dubois", "Eriksson",
		"Fernandez", "Garcia", "Haddad", "Ivanov", "Jensen", "Kowalski",
		"Larsen", "Muller", "Novak", "Okafor", "Petrov", "Quang", "Rossi",
		"Silva", "Tanaka"}
	genders    = []string{"male", "female"}
	browsers   = []string{"Chrome", "Firefox", "Safari", "Internet Explorer"}
	langs      = []string{"en", "de", "fr", "es", "zh", "ru", "pt"}
	images     = []string{"photo.jpg", "snapshot.png", "pic.gif", "image.jpeg"}
	placeWords = []string{"Springfield", "Riverton", "Lakeside", "Elmwood",
		"Northgate", "Ashford", "Brookhaven", "Fairview", "Greenfield",
		"Hillcrest", "Ironbridge", "Junction", "Kingsport", "Longmeadow"}
	tagWords = []string{"Music", "Cinema", "Politics", "Football", "Cooking",
		"Astronomy", "History", "Cycling", "Poetry", "Robotics", "Jazz",
		"Hiking", "Chess", "Photography", "Gardening", "Linguistics"}
	orgWords = []string{"Acme", "Borealis", "Cygnus", "Delphi", "Everest",
		"Fulcrum", "Granite", "Helios", "Ironclad", "Juniper", "Keystone",
		"Lumen", "Meridian", "Northwind"}
	forumWords = []string{"Wall", "Album", "Group", "Circle", "Board", "Club"}
)

func init() {
	for _, v := range [][]string{firstNames, lastNames, genders, browsers,
		langs, images, placeWords, tagWords, orgWords, forumWords} {
		for _, s := range v {
			if !safe(s) {
				panic("snbgen: vocabulary entry contains a delimiter: " + s)
			}
		}
	}
	if !safe(filler) {
		panic("snbgen: the content filler contains a delimiter")
	}
}

// filler is the one buffer every content string is sliced out of, so a
// full-size content column costs no allocation per row.
var filler = buildFiller()

func buildFiller() string {
	const words = "lorem ipsum dolor sit amet consectetur adipiscing elit sed " +
		"do eiusmod tempor incididunt ut labore et dolore magna aliqua enim " +
		"ad minim veniam quis nostrud exercitation ullamco laboris nisi "
	var b strings.Builder
	for b.Len() < 8192 {
		b.WriteString(words)
	}
	return b.String()
}

// pick indexes a vocabulary by a hash of (seed, kind, id, field).
func pick(v []string, seed uint64, k Kind, i int64, field uint64) string {
	return v[hash64(seed, uint64(k), uint64(i), field)%uint64(len(v))]
}

// unit returns a hash-derived float in [0,1).
func unit(seed uint64, k Kind, i int64, field uint64) float64 {
	return float64(hash64(seed, uint64(k), uint64(i), field)>>11) / float64(uint64(1)<<53)
}

// contentLen draws an exponential length with the given mean, so the tail
// is long and the mean is what it says. Zero-length content would make
// `WHERE m.length > 100` select nothing, so the floor is 1.
func contentLen(seed uint64, k Kind, i int64, mean float64) int {
	u := unit(seed, k, i, 90)
	if u >= 1 {
		u = 0.999999
	}
	n := int(-mean * math.Log(1-u))
	if n < 1 {
		n = 1
	}
	if n > 2000 {
		n = 2000
	}
	return n
}

// content slices n bytes out of the shared filler at a hash-derived
// offset.
func content(seed uint64, k Kind, i int64, n int) string {
	off := int(hash64(seed, uint64(k), uint64(i), 91) % uint64(len(filler)-2001))
	return filler[off : off+n]
}

func ipv4(seed uint64, k Kind, i int64) string {
	h := hash64(seed, uint64(k), uint64(i), 92)
	return fmt.Sprintf("%d.%d.%d.%d", byte(h)|1, byte(h>>8), byte(h>>16), byte(h>>24)|1)
}

func urlFor(name string) string { return "http://dbpedia.org/resource/" + name }

// named builds a vocabulary word with the entity id appended, so a
// GROUP BY on the column does not collapse 16,000 tags into 16 groups and
// measure a hash table that never grows.
func named(v []string, seed uint64, k Kind, i int64, field uint64) string {
	return pick(v, seed, k, i, field) + "_" + strconv.FormatInt(i, 10)
}

// Place indices are laid out continents, then countries, then cities, so
// place_isPartOf_place wires the hierarchy from index arithmetic alone.
const (
	numContinents = 6
	numCountries  = 111
)

func continentRange(n int64) (lo, hi int64) { return 0, min(numContinents, n) }

func countryRange(n int64) (lo, hi int64) {
	lo = min(numContinents, n)
	return lo, min(lo+numCountries, n)
}

func cityRange(n int64) (lo, hi int64) {
	_, lo = countryRange(n)
	return lo, n
}

func placeType(i int64) string {
	switch {
	case i < numContinents:
		return "continent"
	case i < numContinents+numCountries:
		return "country"
	default:
		return "city"
	}
}

// isUniversity splits organisations evenly; the loader derives
// :Company and :University from this column and the IC11-shaped bench
// query matches on :Company.
func isUniversity(i int64) bool { return i%2 == 1 }

// vertexHeaders are the column names for each kind, matching the property
// names in internal/ldbc/schema.go exactly. A name that does not match is
// a property the loader drops without a word.
var vertexHeaders = [numKinds]string{
	Person:       "id|firstName|lastName|gender|birthday|locationIP|browserUsed|creationDate",
	Forum:        "id|title|creationDate",
	Post:         "id|imageFile|locationIP|browserUsed|language|content|creationDate|length",
	Comment:      "id|locationIP|browserUsed|content|creationDate|length",
	Place:        "id|name|url|type",
	Tag:          "id|name|url",
	TagClass:     "id|name|url",
	Organisation: "id|type|name|url",
}

// vertexPrefixes are the emitted file names, matching the Prefix fields
// in internal/ldbc/schema.go.
var vertexPrefixes = [numKinds]string{
	Person: "person_0_0", Forum: "forum_0_0", Post: "post_0_0",
	Comment: "comment_0_0", Place: "place_0_0", Tag: "tag_0_0",
	TagClass: "tagclass_0_0", Organisation: "organisation_0_0",
}

// writeVertexFile emits every row of one entity file. Every column is a
// pure function of (kind, id, seed): no vertex file consults another, and
// ids are the dense range [0,n) so an edge endpoint is computable without
// a lookup table.
func writeVertexFile(w *writer, k Kind, c Counts, seed uint64) (int64, error) {
	n := c.Of(k)
	w.header(vertexHeaders[k])
	for i := int64(0); i < n; i++ {
		w.num(i)
		switch k {
		case Person:
			w.field(pick(firstNames, seed, k, i, 1))
			w.field(pick(lastNames, seed, k, i, 2))
			w.field(pick(genders, seed, k, i, 3))
			w.field(birthday(seed, i))
			w.field(ipv4(seed, k, i))
			w.field(pick(browsers, seed, k, i, 4))
			w.field(stamp(k, i, n, seed))
		case Forum:
			w.field(pick(forumWords, seed, k, i, 1) + " of " + pick(firstNames, seed, k, i, 2))
			w.field(stamp(k, i, n, seed))
		case Post:
			writePost(w, seed, i, n)
		case Comment:
			body := content(seed, k, i, contentLen(seed, k, i, 60))
			w.field(ipv4(seed, k, i))
			w.field(pick(browsers, seed, k, i, 4))
			w.field(body)
			w.field(stamp(k, i, n, seed))
			w.num(int64(len(body)))
		case Place:
			name := named(placeWords, seed, k, i, 1)
			w.field(name)
			w.field(urlFor(name))
			w.field(placeType(i))
		case Tag, TagClass:
			name := named(tagWords, seed, k, i, 1)
			w.field(name)
			w.field(urlFor(name))
		case Organisation:
			name := named(orgWords, seed, k, i, 1)
			if isUniversity(i) {
				w.field("university")
			} else {
				w.field("company")
			}
			w.field(name)
			w.field(urlFor(name))
		}
		w.row()
		if w.err != nil {
			return i, w.err
		}
	}
	return n, w.err
}

// writePost emits one Post. LDBC gives roughly one message in seven an
// image and no text; those carry length 0, which is what makes
// `WHERE m.length > 0` a filter with a real selectivity rather than a
// tautology.
func writePost(w *writer, seed uint64, i, n int64) {
	if unit(seed, Post, i, 5) < 0.15 {
		w.field(pick(images, seed, Post, i, 6))
		w.field(ipv4(seed, Post, i))
		w.field(pick(browsers, seed, Post, i, 4))
		w.field(pick(langs, seed, Post, i, 7))
		w.field("")
		w.field(stamp(Post, i, n, seed))
		w.num(0)
		return
	}
	body := content(seed, Post, i, contentLen(seed, Post, i, 120))
	w.field("")
	w.field(ipv4(seed, Post, i))
	w.field(pick(browsers, seed, Post, i, 4))
	w.field(pick(langs, seed, Post, i, 7))
	w.field(body)
	w.field(stamp(Post, i, n, seed))
	w.num(int64(len(body)))
}

// stamp formats a creationDate in the layout internal/ldbc parses and
// exec stores, so a driver-supplied date compares against a loaded one.
func stamp(k Kind, i, n int64, seed uint64) string {
	return creationDate(k, i, n, seed).UTC().Format(exec.DateTimeLayout)
}

// birthday spreads persons over 1980-2000.
func birthday(seed uint64, i int64) string {
	days := int(hash64(seed, uint64(Person), uint64(i), 8) % (20 * 365))
	return time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC).
		AddDate(0, 0, days).Format(exec.DateLayout)
}
