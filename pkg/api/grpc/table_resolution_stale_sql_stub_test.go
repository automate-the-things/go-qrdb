//go:build !qrdb_sql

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

package grpc

// sqlEngineStaleResolutionErrors is empty without qrdb_sql: the SQL engine
// is not compiled in, so it never produces the serialization-failure
// rendering staleResolutionErrors otherwise adds to the parity set. See
// table_resolution_stale_sql_test.go for the qrdb_sql counterpart.
func sqlEngineStaleResolutionErrors(_, _ error) map[string]error {
	return nil
}
