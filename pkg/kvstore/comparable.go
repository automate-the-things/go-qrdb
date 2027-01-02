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

package kvstore

import "reflect"

// UsableAsMapKey reports whether a store may be used as a map or sync.Map
// key.
//
// Routing layers cache one per-tenant service per RESOLVED store, keyed by
// the store itself, because store identity is what distinguishes one tenant's
// backing from another's. That is a sound cache key only for a store whose
// dynamic type is comparable — and KVStore is an interface, so nothing
// requires that. A named slice or map type with value receivers satisfies the
// interface perfectly well, and using such a value as a key panics with
// "hash of unhashable type" on the FIRST operation, before any tenant work
// runs.
//
// A store that cannot be a key is not an error and must not be refused: the
// caller's choice of representation is its own. The cache is an optimization,
// so a non-comparable store simply skips it and gets a freshly built service.
//
// This lives here, beside the interface it interrogates, because three
// routing layers need the identical judgement and two of them did not make
// it: pkg/invite guarded its cache and pkg/user and pkg/role — the very
// packages invite's cache was modelled on — did not, so a contract-compliant
// resolver crashed them (go-qrdb#41). One helper, one answer.
//
// The question is asked of the VALUE, not of its type. reflect.Type.Comparable
// answers whether values of a type are comparable IN PRINCIPLE, and its own
// documentation warns the comparison may still panic. A struct with an `any`
// field and value receivers satisfies KVStore and is a comparable TYPE, so the
// type-level question answers true — and using it as a key panics anyway when
// that field currently holds a slice or a map. Measured:
//
//	struct{any: map[string]int}  Type.Comparable=true  Value.Comparable=false
//	                             -> used as a map key: panics
//	struct{any: string}          Type.Comparable=true  Value.Comparable=true
//
// A safety predicate that answers true for a value that panics is worse than
// no predicate, because every caller is relying on it precisely so it does not
// have to think about this (go-qrdb#55). reflect.Value.Comparable inspects the
// dynamic value and is the question actually being asked.
func UsableAsMapKey(s KVStore) bool {
	return s != nil && reflect.ValueOf(s).Comparable()
}
