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

package user

import (
	"context"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Option configures a kvUserStore at construction time.
type Option func(*kvUserStore)

// WithAuditLogger attaches a compliance-grade audit logger so user
// mutations (create, update, delete, enable, disable) leave an audit
// trail. A nil logger disables emission, so the option is safe to apply
// unconditionally.
func WithAuditLogger(logger audit.AuditLogger) Option {
	return func(s *kvUserStore) {
		s.audit = logger
	}
}

// emitAudit records a successful user mutation. It captures the acting
// identity (Subject + TenantID) from the request context and is a no-op
// when no audit logger is configured. Emission is best-effort per the
// AuditLogger contract and never affects the mutation outcome.
func (s *kvUserStore) emitAudit(ctx context.Context, action string, userID uint64, attrs map[string]any) {
	s.emitAuditForTenant(ctx, "", action, userID, attrs)
}

// emitAuditForTenant is emitAudit with the affected tenant named by the
// caller. A non-empty tenantID wins over the caller identity's tenant: a
// system-driven change (the pending-user reaper) runs with no identity, and
// without the explicit tenant its event would carry none and drop out of
// every tenant-filtered audit query.
func (s *kvUserStore) emitAuditForTenant(ctx context.Context, tenantID, action string, userID uint64, attrs map[string]any) {
	if s.audit == nil {
		return
	}
	var actor string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
		if tenantID == "" {
			tenantID = id.TenantID
		}
	}
	audit.EmitBestEffort(ctx, s.audit, "user", audit.AuditEvent{
		Actor:      actor,
		TenantID:   tenantID,
		Resource:   "user:" + strconv.FormatUint(userID, 10),
		Action:     action,
		Outcome:    audit.OutcomeSuccess,
		Attributes: attrs,
	})
}
