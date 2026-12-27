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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestOperatorIdentityAccess_TenantQualifiedPermissionIsAttestationGated
// proves a peer-attestation policy that gates only the tenant-qualified
// permission is applied to a cross-tenant identity write: naming another
// tenant must not pass the gate authorize applies to every permission.
func TestOperatorIdentityAccess_TenantQualifiedPermissionIsAttestationGated(t *testing.T) {
	for _, perm := range []permission.Permission{permission.UsersWriteTenant, permission.RolesWriteTenant} {
		for _, attested := range []bool{false, true} {
			svc := newRealUserStore(t)
			u := createUser(t, svc, tenantid.System, "op", []string{"operator"})
			cert := mintCert(t, "op", tenantid.System, nil, "")
			enroll(t, svc, u.ID, cert)

			now := time.Now().UTC()
			v := &cacheVerifier{evidence: map[string]cachedEvidence{}}
			gate, err := NewPeerAttestationGate(v, PeerAttestationPolicy{
				Permissions:    []permission.Permission{perm},
				MaxEvidenceAge: 5 * time.Minute,
			})
			if err != nil {
				t.Fatalf("NewPeerAttestationGate: %v", err)
			}
			gate.now = func() time.Time { return now }

			sink := &mockAuditLogger{}
			m := newTestMiddleware(&mockAuthorizer{},
				WithAuthenticator(auth.NewMTLSAuthenticator()),
				WithUserService(svc),
				withOperatorTrails(sink),
				WithPeerAttestationGate(gate),
				WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)),
			)
			ctx, identity, err := m.authenticate(mtlsContext(cert))
			if err != nil {
				t.Fatalf("authenticate: %v", err)
			}
			if attested {
				v.evidence[identityKey(identity.TenantID, identity.Subject)] = cachedEvidence{
					peerThumbprint: user.ComputeSPKIThumbprint(cert.cert),
					collectedAt:    now.Add(-time.Minute),
					passed:         true,
				}
			}

			_, err = m.AuthorizeOperatorIdentityAccess(ctx, "acme", perm)
			if attested {
				if err != nil {
					t.Fatalf("%s: attested operator refused: %v", perm, err)
				}
			} else {
				var refusal *PeerAttestationRefusedError
				if !errors.As(err, &refusal) || refusal.Reason != PeerAttestationNoEvidence || refusal.Permission != perm ||
					refusal.Subject != identity.Subject || refusal.TenantID != identity.TenantID {
					t.Fatalf("%s: unattested operator = %v, want a %s peer-attestation refusal", perm, err, PeerAttestationNoEvidence)
				}
			}
			if v.callCount() != 1 {
				t.Fatalf("%s attested=%v: verifier calls = %d, want 1", perm, attested, v.callCount())
			}
		}
	}
}
