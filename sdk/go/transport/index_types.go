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

package transport

// IndexConfig configures a secondary index at creation time. The zero value
// describes the server's default index: non-unique, non-sparse,
// string-ordered and case-SENSITIVE.
type IndexConfig struct {
	// Unique enforces a one-to-one mapping between indexed values and keys.
	Unique bool `json:"unique"`

	// Sparse skips keys where the indexed field is absent.
	Sparse bool `json:"sparse"`

	// Numeric encodes field values as order-preserving numeric terms --
	// integers and floats of any sign and magnitude -- so byte ordering
	// matches numeric ordering. A value that does not parse as a number, and
	// NaN, is not indexed.
	Numeric bool `json:"numeric"`

	// CaseInsensitive folds string field values on write, backfill and lookup,
	// so "Alpha" and "alpha" are the same term.
	//
	// Named for the non-default so the zero value is the default and so the
	// field agrees with the wire encoding underneath it: both mark the
	// POSITIVE claim, and an absent value therefore means case-sensitive --
	// what every request written before this field existed meant
	// (go-qrdb#34).
	CaseInsensitive bool `json:"case_insensitive"`

	// KeyPrefix is the key scope the index covers, relative to the namespace
	// the server gives the index name: only keys under it are indexed, and a
	// unique index is unique only among them. Empty, the zero value, covers
	// every key.
	KeyPrefix string `json:"key_prefix"`
}

// IndexQueryResponse is the response from an index query operation.
type IndexQueryResponse struct {
	Keys []string `json:"keys"`
}

// IndexScanEntry maps an index value to its matching entity keys.
type IndexScanEntry struct {
	Value string   `json:"value"`
	Keys  []string `json:"keys"`
}

// OptionalBytes renders an optional string bound as the []byte a proto or
// service call carries. A nil pointer becomes a nil slice — an OPEN bound —
// while a non-nil pointer always becomes a non-nil slice, so an explicit empty
// bound survives as a present-but-empty value rather than collapsing to open
// (go-qrdb#36).
func OptionalBytes(p *string) []byte {
	if p == nil {
		return nil
	}
	b := make([]byte, len(*p))
	copy(b, *p)
	return b
}

// OptionalString is the inverse of OptionalBytes: a nil slice is an open bound
// (nil pointer), a non-nil slice is a present bound. It lets a store adapter
// that speaks []byte thread open bounds through the *string transport contract.
func OptionalString(b []byte) *string {
	if b == nil {
		return nil
	}
	s := string(b)
	return &s
}

// IndexScanResponse is the response from an index scan operation.
type IndexScanResponse struct {
	Entries []IndexScanEntry `json:"entries"`
}

// IndexListResponse is the response from listing all indexes.
type IndexListResponse struct {
	Names []string `json:"names"`
}
