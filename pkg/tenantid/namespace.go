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

package tenantid

import "bytes"

// NamespaceOf returns the "<tenant>/<db>/" namespace prefix key lies under,
// and false when key cannot lie under any (tenant, database) namespace.
//
// It is structural, deliberately: a key has a namespace exactly when it has
// the shape tenant.ComposeNamespace produces -- a non-empty segment, '/', a
// non-empty segment, '/' -- whatever the segments say. It does not ask
// whether the tenant exists or whether its id would pass validation, so no
// tenant's database, known to this node or not, can fall outside it. A key
// that merely looks namespaced (an internal record such as
// "__sys:cluster/features/x") is reported as namespaced too; for the
// node-keyspace compaction that relies on this, that errs toward keeping
// history, never toward discarding a tenant's.
//
// It lives in this leaf package so packages below pkg/tenant in the import
// graph -- pkg/compaction among them -- apply the one rule.
func NamespaceOf(key []byte) ([]byte, bool) {
	first := bytes.IndexByte(key, '/')
	if first <= 0 {
		return nil, false
	}
	second := bytes.IndexByte(key[first+1:], '/')
	if second <= 0 {
		return nil, false
	}
	return key[:first+1+second+1], true
}
