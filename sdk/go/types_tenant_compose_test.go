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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/tenant"

// The tenant status-change auditor seam is reachable through the SDK as the
// pkg/tenant names themselves: a pointer to an interface converts only to a
// pointer to the identical interface, so these fail to compile unless each
// SDK name is an alias, and the option keeps the pkg/tenant signature.
var (
	_ *tenant.StatusChangeAuditor                                 = (*TenantStatusChangeAuditor)(nil)
	_ *tenant.StatusAuditWiring                                   = (*TenantStatusAuditWiring)(nil)
	_ func(tenant.StatusChangeAuditor) tenant.TenantServiceOption = WithTenantStatusChangeAuditor
	_ TenantStatusAuditWiring                                     = (*tenant.TenantService)(nil)
)
