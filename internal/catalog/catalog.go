// Package catalog resolves schema names to the uint16 ids that core/kv keys
// carry. Reads are lock-free-ish (RWMutex) and served from memory: the
// planner touches it once per name per query.
package catalog

// Catalog resolves schema names to the uint16 ids that core/kv keys carry.
// Reads are lock-free-ish (RWMutex) and served from memory: the planner
// touches it once per name per query.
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
