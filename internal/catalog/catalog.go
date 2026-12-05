// Package catalog resolves schema names to the uint16 ids that core/kv keys
// carry. Reads are lock-free-ish (RWMutex) and served from memory: the
// planner touches it once per name per query.
package catalog

// Catalog resolves schema names to the uint16 ids that core/kv keys carry.
// Reads are lock-free-ish (RWMutex) and served from memory: the planner
// touches it once per name per query.
// ExternalIDProp is the property name a vertex's external (source-assigned)
// id is stored under.
//
// It is a convention with teeth: the ext-id dictionary is keyed on
// (label, external id), so a vertex carrying this property must have a
// dictionary entry agreeing with it, and the planner turns an equality on
// it into a point lookup rather than a label scan. Every writer that sets
// it must therefore also record it -- see kv.Txn.PutExtID.
const ExternalIDProp = "id"

type Catalog interface {
	LabelID(name string) (uint16, bool)
	EdgeTypeID(name string) (uint16, bool)
	PropID(name string) (uint16, bool)
	LabelName(id uint16) string
	EdgeTypeName(id uint16) string
	PropName(id uint16) string
}

// Mutable is the ingest-side surface: it registers names not seen before.
type Mutable interface {
	Catalog
	EnsureLabel(name string) (uint16, error)
	EnsureEdgeType(name string) (uint16, error)
	EnsureProp(name string) (uint16, error)
}

// ns identifies one of the three independent id namespaces.
type ns byte

const (
	nsLabel ns = 1
	nsEType ns = 2
	nsProp  ns = 3
)

// The namespaces as Entry.NS carries them.
const (
	NSLabel    = uint8(nsLabel)
	NSEdgeType = uint8(nsEType)
	NSProp     = uint8(nsProp)
)
