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

package idpmap

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// WithAuditLogger attaches a compliance-grade audit logger, so that every
// mapping created or deleted leaves an audit record. A nil logger disables
// emission.
func WithAuditLogger(logger audit.AuditLogger) Option {
	return func(s *kvMappingStore) { s.audit = logger }
}

// emitAudit records a successful create or delete of m, with the acting
// identity of the context. Emission is best-effort per the AuditLogger
// contract and never affects the outcome of the operation.
func (s *kvMappingStore) emitAudit(ctx context.Context, action string, m *Mapping, extra map[string]any) {
	if s.audit == nil {
		return
	}
	var actor, tenantID string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
		tenantID = id.TenantID
	}
	attrs := map[string]any{
		"tenantID": m.TenantID,
		"provider": m.Provider,
		"claim":    m.Claim,
		"value":    m.Value,
		"prefix":   m.Prefix,
		"roleID":   m.RoleID,
	}
	for k, v := range extra {
		attrs[k] = v
	}
	audit.EmitBestEffort(ctx, s.audit, "idpmap", audit.AuditEvent{
		Actor:      actor,
		TenantID:   tenantID,
		Resource:   "idp_mapping:" + m.ID,
		Action:     action,
		Outcome:    audit.OutcomeSuccess,
		Attributes: attrs,
	})
}
