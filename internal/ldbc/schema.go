// Package ldbc loads the LDBC SNB Interactive CSV dataset (the
// `csv_composite` serializer) into a Triegraph node (spec §13.4).
package ldbc

import "triegraph/internal/catalog"

// LDBC SNB Interactive CSV layout (the `csv_composite` serializer). Each
// entry names the file's prefix, the label it produces, and how each column
// is stored.
type vertexFile struct {
	Prefix string // file name prefix, e.g. "person_0_0"
	Label  string // "Person"
	Props  []propSpec

	// TypeColumn names a column whose value is itself a label. LDBC folds
	// several entity types into one file — place.type is city/country/
	// continent, organisation.type is company/university — and the
	// Interactive reads match on those (`MATCH (c:Country)`), not on the
	// file's umbrella label. Loading only the umbrella label makes those
	// queries fail with "unknown label".
	TypeColumn string
}

// propKind is how a CSV column is stored. LDBC ships everything as text;
// storing it all as text makes `WHERE m.length > 100` a string comparison.
type propKind uint8

const (
	propString propKind = iota
	propInt
	propDate     // yyyy-MM-dd
	propDateTime // yyyy-MM-dd'T'HH:mm:ss.SSS+0000
)

type propSpec struct {
	Name string
	Kind propKind
}

func str(names ...string) []propSpec {
	out := make([]propSpec, 0, len(names))
	for _, n := range names {
		out = append(out, propSpec{Name: n})
	}
	return out
}

func with(base []propSpec, extra ...propSpec) []propSpec {
	return append(append([]propSpec(nil), base...), extra...)
}

type edgeFile struct {
	Prefix  string // "person_knows_person_0_0"
	EType   string // "KNOWS"
	FromLbl string // "Person"
	ToLbl   string // "Person"

	// LDBC gives some relationships properties (KNOWS.creationDate,
	// HAS_MEMBER.joinDate, STUDY_AT.classYear). M1 cannot bind a
	// relationship variable at all — cursors yield neighbours, not edge
	// identities — so there is nothing that could read them and the loader
	// does not pretend to store them. They arrive with relationship
	// binding, not before.
}

// extIDProp is the property name every entity's external LDBC id is
// stored under. It is not listed in any vertexFile's Props: every entity
// file has an id column by definition, so the loader binds it centrally
// rather than relying on eight schema entries to remember it.
//
// It is catalog's constant, not a local one, because the planner turns an
// equality on that property into an ext-id dictionary lookup: the loader
// and the planner have to mean the same property or the seek answers a
// different question than the filter it replaced.
const extIDProp = catalog.ExternalIDProp

// vertexFiles covers every entity the Interactive complex reads touch.
var vertexFiles = []vertexFile{
	{Prefix: "person_0_0", Label: "Person", Props: with(
		str("firstName", "lastName", "gender", "locationIP", "browserUsed"),
		propSpec{Name: "birthday", Kind: propDate},
		propSpec{Name: "creationDate", Kind: propDateTime},
	)},
	{Prefix: "post_0_0", Label: "Post", Props: with(
		str("imageFile", "locationIP", "browserUsed", "language", "content"),
		propSpec{Name: "creationDate", Kind: propDateTime},
		propSpec{Name: "length", Kind: propInt},
	)},
	{Prefix: "comment_0_0", Label: "Comment", Props: with(
		str("locationIP", "browserUsed", "content"),
		propSpec{Name: "creationDate", Kind: propDateTime},
		propSpec{Name: "length", Kind: propInt},
	)},
	{Prefix: "forum_0_0", Label: "Forum", Props: with(
		str("title"),
		propSpec{Name: "creationDate", Kind: propDateTime},
	)},
	{Prefix: "place_0_0", Label: "Place", Props: str("name", "url", "type"),
		TypeColumn: "type"},
	{Prefix: "tag_0_0", Label: "Tag", Props: str("name", "url")},
	{Prefix: "tagclass_0_0", Label: "TagClass", Props: str("name", "url")},
	{Prefix: "organisation_0_0", Label: "Organisation", Props: str("type", "name", "url"),
		TypeColumn: "type"},
}

// edgeFiles covers the relationships the Interactive complex reads
// traverse, including the ones IC1/IC3/IC11 need (studyAt, workAt,
// isPartOf) that a "just the obvious ones" subset leaves out.
var edgeFiles = []edgeFile{
	{"person_knows_person_0_0", "KNOWS", "Person", "Person"},
	{"person_likes_post_0_0", "LIKES", "Person", "Post"},
	{"person_likes_comment_0_0", "LIKES", "Person", "Comment"},
	{"post_hasCreator_person_0_0", "HAS_CREATOR", "Post", "Person"},
	{"comment_hasCreator_person_0_0", "HAS_CREATOR", "Comment", "Person"},
	{"comment_replyOf_post_0_0", "REPLY_OF", "Comment", "Post"},
	{"comment_replyOf_comment_0_0", "REPLY_OF", "Comment", "Comment"},
	{"forum_containerOf_post_0_0", "CONTAINER_OF", "Forum", "Post"},
	{"forum_hasMember_person_0_0", "HAS_MEMBER", "Forum", "Person"},
	{"forum_hasModerator_person_0_0", "HAS_MODERATOR", "Forum", "Person"},
	{"forum_hasTag_tag_0_0", "HAS_TAG", "Forum", "Tag"},
	{"person_isLocatedIn_place_0_0", "IS_LOCATED_IN", "Person", "Place"},
	{"post_isLocatedIn_place_0_0", "IS_LOCATED_IN", "Post", "Place"},
	{"comment_isLocatedIn_place_0_0", "IS_LOCATED_IN", "Comment", "Place"},
	{"organisation_isLocatedIn_place_0_0", "IS_LOCATED_IN", "Organisation", "Place"},
	{"place_isPartOf_place_0_0", "IS_PART_OF", "Place", "Place"},
	{"person_hasInterest_tag_0_0", "HAS_INTEREST", "Person", "Tag"},
	{"post_hasTag_tag_0_0", "HAS_TAG", "Post", "Tag"},
	{"comment_hasTag_tag_0_0", "HAS_TAG", "Comment", "Tag"},
	{"person_studyAt_organisation_0_0", "STUDY_AT", "Person", "Organisation"},
	{"person_workAt_organisation_0_0", "WORK_AT", "Person", "Organisation"},
	{"tag_hasType_tagclass_0_0", "HAS_TYPE", "Tag", "TagClass"},
	{"tagclass_isSubclassOf_tagclass_0_0", "IS_SUBCLASS_OF", "TagClass", "TagClass"},
}

// derivedLabels are the labels a TypeColumn can produce, registered up
// front so ids stay dense and a query naming one resolves even before any
// row carrying it has been read.
var derivedLabels = []string{
	"City", "Country", "Continent", "Company", "University",
}
