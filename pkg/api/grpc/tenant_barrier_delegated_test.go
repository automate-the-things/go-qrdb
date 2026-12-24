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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import (
	"context"
	"crypto/x509"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

const barrierDelegatedPrincipal = "grpc-barrier-deleg-test"

func init() {
	permission.RegisterRoleGrant(barrierDelegatedPrincipal, permission.TenantBarrierSeal, permission.TenantBarrierOfficerList)
}

// newDelegatedBarrierServer returns a tenant barrier server whose gate
// verifies a #873 delegation for acme and audits every delegated decision,
// and a context bound to that delegation exactly as an mTLS request
// presenting it would be.
func newDelegatedBarrierServer(t *testing.T) (*tenantBarrierServer, context.Context) {
	t.Helper()
	d := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: barrierDelegatedPrincipal,
		Scope: []string{string(permission.TenantBarrierSeal), string(permission.TenantBarrierOfficerList)}})
	roles := authtest.BuiltInRoles(t, "acme", "bob-corp")
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
		authmw.WithDelegationVerifier(d.Authenticator),
		authmw.WithAuditLogger(audit.NewDecisionLogger(audit.NewRingBuffer(8))))
	ctx, _, err := mw.AuthenticateDelegation(t.Context(), []*x509.Certificate{d.Certificate})
	if err != nil {
		t.Fatalf("AuthenticateDelegation: %v", err)
	}
	return &tenantBarrierServer{svc: newMockTenantService(), authMW: mw}, ctx
}

// TestTenantBarrierGate_Delegated_SealAndOfficerList proves a #873
// delegation for acme passes the seal and officer_list gates in acme.
func TestTenantBarrierGate_Delegated_SealAndOfficerList(t *testing.T) {
	srv, ctx := newDelegatedBarrierServer(t)

	if _, err := srv.Seal(ctx, &pb.TenantBarrierSealRequest{TenantId: "acme"}); err != nil {
		t.Fatalf("delegated Seal in acme: %v; want the gate to pass", err)
	}
	if _, err := srv.OfficerList(ctx, &pb.TenantBarrierOfficerListRequest{TenantId: "acme"}); err != nil {
		t.Fatalf("delegated OfficerList in acme: %v; want the gate to pass", err)
	}
}

// TestTenantBarrierGate_Delegated_CrossTenantDenied proves the same
// delegation is PermissionDenied on another tenant's barrier.
func TestTenantBarrierGate_Delegated_CrossTenantDenied(t *testing.T) {
	srv, ctx := newDelegatedBarrierServer(t)

	if _, err := srv.Seal(ctx, &pb.TenantBarrierSealRequest{TenantId: "bob-corp"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("delegated Seal in bob-corp: %v; want PermissionDenied", err)
	}
	if _, err := srv.OfficerList(ctx, &pb.TenantBarrierOfficerListRequest{TenantId: "bob-corp"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("delegated OfficerList in bob-corp: %v; want PermissionDenied", err)
	}
}
