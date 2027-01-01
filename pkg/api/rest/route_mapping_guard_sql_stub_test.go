//go:build !qrdb_sql && !integration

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

package rest

import "github.com/jeremyhahn/go-qrdb/pkg/service"

// sqlGuardOptions is empty without qrdb_sql: there is no SQL service to
// wire in, and therefore no /sql/query or /v1/sql/query route for the guard
// to cover. See route_mapping_guard_sql_test.go for the qrdb_sql
// counterpart.
func sqlGuardOptions(_ service.KVServicer, _ service.DatabaseServicer) []ServerOption {
	return nil
}
