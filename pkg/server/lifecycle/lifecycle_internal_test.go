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

package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
)

// OnboardingAuditForTest returns the audit wiring BuildServices handed the
// tenant onboarding service: its pending-record store, its audit sink, the
// tenant's trail and the node-local trail.
func (n *Node) OnboardingAuditForTest() (pending tenantadmin.AuditStore, sink, tenantTrail, localTrail audit.AuditLogger) {
	w := n.onboardingAudit
	return w.PendingAudit, w.Audit, w.TenantTrail, w.LocalTrail
}
