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

package mcp

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// allowAllTenantScope is a tenantScopeAuthorizer stub that permits every
// target tenant, isolating handler-behavior tests from authorization. It
// carries no build constraint, so every test compilation context that
// includes the tenant-barrier or enable-encryption handlers can reference it.
func allowAllTenantScope(_ context.Context, _ string, _ permission.Permission) error {
	return nil
}
