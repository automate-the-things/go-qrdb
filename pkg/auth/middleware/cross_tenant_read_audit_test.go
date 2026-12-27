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

package middleware

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// wantCrossReadEntry asserts the one recorded entry names the principal,
// its home tenant and the target tenant, with the given result.
func wantCrossReadEntry(t *testing.T, log *mockAuditLogger, subject, home, target, want string) {
	t.Helper()
	if len(log.entries) != 1 {
		t.Fatalf("audit entries = %d, want 1", len(log.entries))
	}
	e := log.entries[0]
	if e.Result != want {
		t.Fatalf("result = %v, want %v", e.Result, want)
	}
	if e.Subject != subject || e.TenantID != home {
		t.Fatalf("entry subject/tenant = %q/%q, want %q/%q", e.Subject, e.TenantID, subject, home)
	}
	for key, val := range map[string]string{
		crossReadTargetTenantAuditKey:    target,
		crossReadPrincipalAuditKey:       subject,
		crossReadPrincipalTenantAuditKey: home,
	} {
		if got := e.Metadata[key]; got != val {
			t.Fatalf("metadata %s = %q, want %q", key, got, val)
		}
	}
}

func TestAuthorizeCrossTenantRead_AdmittedIsAudited(t *testing.T) {
	for _, perm := range iamReadPerms {
		log := &mockAuditLogger{}
		m := builtInMiddleware(t, WithIsolationPolicyReader(operatorAccess()), WithAuditLogger(log))
		if _, err := m.AuthorizeCrossTenantRead(rootCtx(), "acme", perm); err != nil {
			t.Fatalf("%s: admitted read refused: %v", perm, err)
		}
		wantCrossReadEntry(t, log, "root", tenantid.System, "acme", audit.ResultSuccess)
		if res := log.entries[0].Resource; res != crossTenantReadPermission[perm].String() {
			t.Fatalf("%s: resource = %q, want the :cross permission", perm, res)
		}
	}
}

func TestAuthorizeCrossTenantRead_AuditFailureRefuses(t *testing.T) {
	writeErr := errors.New("audit sink down")
	// FailOpen is the operator's choice about refusals; an admitted cross
	// read is still refused when it cannot be recorded.
	for _, policy := range []audit.FailurePolicy{audit.FailOpen, audit.FailClosed} {
		log := &mockAuditLogger{err: writeErr}
		m := builtInMiddleware(t,
			WithIsolationPolicyReader(operatorAccess()),
			WithAuditLogger(log),
			WithAuditFailurePolicy(policy),
		)
		for _, perm := range iamReadPerms {
			got, err := m.AuthorizeCrossTenantRead(rootCtx(), "acme", perm)
			if got != nil {
				t.Fatalf("%s/%s: context returned with an unrecorded read", policy, perm)
			}
			var gate *audit.GateError
			if !errors.As(err, &gate) || !errors.Is(err, writeErr) {
				t.Fatalf("%s/%s: err = %v, want audit gate error", policy, perm, err)
			}
		}
	}
}

func TestAuthorizeCrossTenantRead_StrictRefusalIsAudited(t *testing.T) {
	r := operatorAccess()
	r.tenants["acme"] = tenant.TenantIsolationPolicyStrict
	log := &mockAuditLogger{}
	m := builtInMiddleware(t, WithIsolationPolicyReader(r), WithAuditLogger(log))
	_, err := m.AuthorizeCrossTenantRead(rootCtx(), "acme", iamReadPerms[0])
	wantIsolationRefusal(t, err, tenant.ClusterIsolationPolicyStrict, false)
	wantCrossReadEntry(t, log, "root", tenantid.System, "acme", audit.ResultDenied)
}

// Only the system admin holds the :cross reads. Every other built-in role of
// the system tenant is refused before the target tenant is looked at, and the
// refusal is recorded against the target.
func TestAuthorizeCrossTenantRead_SystemNonAdminRolesRefused(t *testing.T) {
	for _, name := range []string{role.RoleNameAuditor, role.RoleNameSO, role.RoleNameOperator, role.RoleNameUser} {
		t.Run(name, func(t *testing.T) {
			reader := operatorAccess()
			log := &mockAuditLogger{}
			m := builtInMiddleware(t, WithIsolationPolicyReader(reader), WithAuditLogger(log))
			id := &auth.Identity{
				Subject:  name + "-1",
				TenantID: tenantid.System,
				Roles:    []string{role.SystemRoleID(tenantid.System, name)},
			}
			for _, perm := range iamReadPerms {
				log.entries = nil
				got, err := m.AuthorizeCrossTenantRead(as(id), "acme", perm)
				if err == nil || got != nil {
					t.Fatalf("%s: system %s admitted to read acme", perm, name)
				}
				var iso *CrossTenantIsolationError
				if errors.As(err, &iso) {
					t.Fatalf("%s: refusal reached the isolation check: %v", perm, err)
				}
				wantCrossReadEntry(t, log, name+"-1", tenantid.System, "acme", audit.ResultDenied)
			}
		})
	}
}
