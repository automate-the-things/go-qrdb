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

package role

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Option configures a kvRoleStore at construction time.
type Option func(*kvRoleStore)

// WithAuditLogger attaches a compliance-grade audit logger so role
// mutations (create, update, delete) leave an audit trail. A nil logger
// disables emission, so the option is safe to apply unconditionally.
func WithAuditLogger(logger audit.AuditLogger) Option {
	return func(s *kvRoleStore) {
		s.audit = logger
	}
}

// emitAudit records a successful role mutation. It captures the acting
// identity (Subject + TenantID) from the request context and is a no-op
// when no audit logger is configured. Emission is best-effort per the
// AuditLogger contract and never affects the mutation outcome.
func (s *kvRoleStore) emitAudit(ctx context.Context, action, resource string, attrs map[string]any) {
	if s.audit == nil {
		return
	}
	var actor, tenantID string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
		tenantID = id.TenantID
	}
	audit.EmitBestEffort(ctx, s.audit, "role", audit.AuditEvent{
		Actor:      actor,
		TenantID:   tenantID,
		Resource:   resource,
		Action:     action,
		Outcome:    audit.OutcomeSuccess,
		Attributes: attrs,
	})
}
