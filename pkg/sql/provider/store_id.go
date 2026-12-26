//go:build qrdb_sql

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

package provider

// storeID names the (tenant, database) store a relational table's rows, its
// row locks and its planner estimates live in. It is a struct rather than a
// joined string so no tenant or database name can be read as part of the
// other; the one place it is rendered as a string is lockScope.
type storeID struct {
	tenant, db string
}

// lockScope is the scope the store's row-lock table is named by (see
// rowlock.New): "<tenant>/<database>". A transaction folds its lock release
// into its commit only when this matches the scope its lock owner is bound
// to, so both sides must render it here.
func (s storeID) lockScope() string {
	return s.tenant + "/" + s.db
}
