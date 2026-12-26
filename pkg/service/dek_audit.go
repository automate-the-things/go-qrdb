// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
		} else if _, software := s.provider.(*dek.Keyring); software {
			ev.Attributes["earlier_revisions"] = "removed"
		}
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dekAuditSettleTimeout)
		defer cancel()
		audit.EmitBestEffort(actx, s.audit, dekAuditComponent, ev)
	}, nil
}
