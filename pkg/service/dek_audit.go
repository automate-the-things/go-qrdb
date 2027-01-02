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

package service

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
)

const (
	// actionDEKKeyDestroy records the destroy of a named data key.
	actionDEKKeyDestroy = "dek.key_destroy"

	// dekAuditComponent labels a destroy record that could not be written, on
	// qrdb_audit_write_failures_total{component=...}.
	dekAuditComponent = "dek"

	// dekAuditSettleTimeout bounds the write of a destroy's outcome record,
	// which is made after the key is destroyed or the destroy refused and so
	// does not ride on the request's budget.
	dekAuditSettleTimeout = 5 * time.Second
)

// WithDEKAudit records every destroy of a named key to logger under policy.
// A nil logger records nothing.
func WithDEKAudit(logger audit.AuditLogger, policy audit.FailurePolicy) func(*DEKService) {
	return func(s *DEKService) {
		s.audit, s.auditPolicy = logger, policy
	}
}

// beginDestroyAudit writes the permitted record of the destroy of keyName,
// gated by the failure policy, and returns the function that writes the
// outcome record on its own bound.
//
// A success over the software keyring says the earlier revisions of the key's
// record were removed, which is part of that keyring's destroy. A composer's
// device holds its keys elsewhere and makes no such statement, so neither
// does its record.
func (s *DEKService) beginDestroyAudit(ctx context.Context, tenantID, keyName string) (func(error), error) {
	if s.audit == nil {
		return func(error) {}, nil
	}
	event := func(outcome string) audit.AuditEvent {
		ev := audit.AuditEvent{
			TenantID:   tenantID,
			Resource:   "dek",
			Action:     actionDEKKeyDestroy,
			Outcome:    outcome,
			Attributes: map[string]any{"key_name": keyName},
		}
		if id := auth.IdentityFromContext(ctx); id != nil {
			ev.Actor = id.Subject
		}
		return ev
	}
	if err := audit.EmitGated(ctx, s.audit, dekAuditComponent, s.auditPolicy, event(audit.OutcomePermitted)); err != nil {
		return nil, err
	}
	return func(err error) {
		ev := event(audit.OutcomeSuccess)
		if err != nil {
			ev.Outcome = audit.OutcomeFailure + ":destroy-failed"
		} else if servesSoftwareKeyring(s.provider) {
			ev.Attributes["earlier_revisions"] = "removed"
		}
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dekAuditSettleTimeout)
		defer cancel()
		audit.EmitBestEffort(actx, s.audit, dekAuditComponent, ev)
	}, nil
}

// servesSoftwareKeyring reports whether provider is the software keyring, or a
// wrapper that says it serves through one. Only that keyring removes a
// destroyed key's earlier revisions, so any other provider's destroy is
// recorded without the removal.
func servesSoftwareKeyring(provider dek.Provider) bool {
	if _, ok := provider.(*dek.Keyring); ok {
		return true
	}
	w, ok := provider.(interface{ SoftwareKeyring() *dek.Keyring })
	return ok && w.SoftwareKeyring() != nil
}
