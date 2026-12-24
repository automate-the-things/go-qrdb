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

package index

import "bytes"

// CatalogPrefix is the raw state-machine key prefix the secondary-index
// catalog is stored under. Each record is keyed by the index name and holds
// the index-create command payload exactly as protocol.DecodeIndexCreateOpts
// reads it, so the definition an engine restores on open is the one the
// create applied, with no second encoding to drift from it.
//
// The catalog is replicated state like the lease table: the create and drop
// write it in the apply batch, snapshots carry it and replica hashes cover
// it, and the leading 0x00 keeps it out of user key enumeration.
const CatalogPrefix = "\x00qrdb.index/"

// IsCatalogKey reports whether k is an index-catalog record.
func IsCatalogKey(k []byte) bool {
	return bytes.HasPrefix(k, []byte(CatalogPrefix))
}

// CatalogKey returns the catalog key of the index named name.
func CatalogKey(name string) []byte {
	return []byte(CatalogPrefix + name)
}

// CatalogRange returns the half-open key range [start, end) that holds every
// catalog record.
func CatalogRange() (start, end []byte) {
	start = []byte(CatalogPrefix)
	end = []byte(CatalogPrefix)
	end[len(end)-1]++
	return start, end
}
