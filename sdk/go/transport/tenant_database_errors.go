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

import "strconv"

// TenantDatabaseAccessDeniedError is returned when a tenant attempts to
// access a database that belongs to a different tenant.
type TenantDatabaseAccessDeniedError struct {
	TenantID string
	Database string
}

// Error returns a human-readable description of the access denial.
func (e *TenantDatabaseAccessDeniedError) Error() string {
	return "transport: tenant " + strconv.Quote(e.TenantID) +
		" access denied for database " + strconv.Quote(e.Database)
}
