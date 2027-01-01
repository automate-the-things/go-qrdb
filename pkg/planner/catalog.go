// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package planner

// IndexInfo describes a single available index that the planner may consider
// when selecting an execution strategy. For single-field indexes, FieldName
// and FieldType are used. For compound indexes, FieldNames and FieldTypes
// are used instead.
type IndexInfo struct {
	// Name is the fully-qualified index identifier, e.g. "mydb.users.Email"
	// or "mydb.messages.ConversationID_Timestamp" for compound indexes.
	Name string

	// FieldName is the struct field name covered by this index, e.g. "Email".
	// Used for single-field indexes. Ignored when FieldNames is non-empty.
	FieldName string

	// FieldNames is an ordered list of struct field names for compound
	// indexes. When non-empty, this is a compound index and FieldName
	// is ignored.
	FieldNames []string

	// Unique reports whether the index enforces a uniqueness constraint.
	Unique bool

	// FieldType is the Go type name of the indexed field, e.g. "string",
	// "uint64", "int64", "float64".
	// Used for single-field indexes.
	FieldType string

	// FieldTypes is an ordered list of Go type names for compound indexes.
	// Must be the same length as FieldNames when set. A member of type
	// "time.Time" is part of the index's key, but no condition on it is
	// answered from the index (timeFieldType).
	FieldTypes []string
}

// timeFieldType is the Go type name of a time member of a compound index. The
// index holds the time's JSON text, which does not sort in time order and
// differs between two offsets of one instant, so the planner uses only the
// members before it.
const timeFieldType = "time.Time"

// numericFieldTypes is the set of Go type names whose index terms are
// numbers rather than text (index.IndexValueTypeNumeric).
var numericFieldTypes = map[string]struct{}{
	"int": {}, "int8": {}, "int16": {}, "int32": {}, "int64": {},
	"uint": {}, "uint8": {}, "uint16": {}, "uint32": {}, "uint64": {},
	"float32": {}, "float64": {},
}

// isNumericFieldType reports whether an index over a field of the named Go
// type holds numeric terms. A numeric index answers ranges in numeric order
// and cannot answer OpPrefix, which is a statement about the value's
// decimal TEXT: the prefix "1" names 1, 10 and 123 but not 2, while the
// numeric interval starting at 1 includes 2.
func isNumericFieldType(fieldType string) bool {
	_, ok := numericFieldTypes[fieldType]
	return ok
}

// IsCompound reports whether this describes a compound (multi-field) index.
func (ii IndexInfo) IsCompound() bool {
	return len(ii.FieldNames) > 1
}

// IndexCatalog provides the set of indexes available for the planner to
// consider when building a query plan.
type IndexCatalog interface {
	// AvailableIndexes returns all indexes that the planner may use.
	// The returned slice must not be modified by the caller.
	AvailableIndexes() []IndexInfo
}

// StaticCatalog is an IndexCatalog backed by a fixed slice of IndexInfo
// values supplied at construction time. It is safe for concurrent read
// access after construction.
type StaticCatalog struct {
	indexes []IndexInfo
}

// NewStaticCatalog creates a StaticCatalog from the provided index descriptors.
// The caller's slice is copied so subsequent modifications have no effect.
func NewStaticCatalog(indexes []IndexInfo) *StaticCatalog {
	cp := make([]IndexInfo, len(indexes))
	copy(cp, indexes)
	return &StaticCatalog{indexes: cp}
}

// AvailableIndexes implements IndexCatalog and returns all indexes in the
// catalog. The returned slice is a copy; callers may not modify it.
func (c *StaticCatalog) AvailableIndexes() []IndexInfo {
	cp := make([]IndexInfo, len(c.indexes))
	copy(cp, c.indexes)
	return cp
}
