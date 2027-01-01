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

package conformance

import (
	"errors"
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// planCreatePerms is what an operator needs to create a tenant and read it
// back, with the capability report the client reads before it sends a plan.
var planCreatePerms = []permission.Permission{
	permission.TenantsCreate, permission.TenantsCreateCross,
	permission.TenantsRead, permission.TenantsReadCross,
	permission.AdminCapabilities,
}

// withTeamPlan gives the node a catalogue with the one plan "team": ten
// databases, no keys at all, and a raft group of its own.
func withTeamPlan(cfg *qrdbconfig.Config) {
	cfg.Tenant.Plans = quota.Catalogue{{
		ID: "team", Name: "Team",
		Quotas:       map[string]int64{"databases": 10, "keys": 0},
		Entitlements: map[string]quota.EntitlementValue{"dedicated_raft": {Granted: true}},
	}}
}

// planCreate is a create of id under plan, with a new CSR for its admin.
func planCreate(t *testing.T, id, plan string) *transport.CreateTenantRequest {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatalf("new CSR: %v", err)
	}
	return &transport.CreateTenantRequest{
		ID: id, Name: id, IsolationType: transport.TenantIsolationType(tenant.IsolationPrefix), Plan: plan,
		AdminUsername: "alice", AdminCSRPEM: string(csrPEM),
	}
}

// TestTenantCreateWithPlanConformance: on every transport a create that names
// a plan answers with the tenant as the plan makes it, and the tenant reads
// back the same. A plan the catalogue does not have is refused and creates
// nothing, and so is a plan named by a caller without tenants:set_plan, who
// still creates a tenant that names none.
func TestTenantCreateWithPlanConformance(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			t.Run("granted", func(t *testing.T) {
				c := bootConfiguredCell(t, tk, withTeamPlan, func(*node.Node) {},
					append([]permission.Permission{permission.TenantsSetPlan}, planCreatePerms...)...)
				ctx := c.callerCtx(t, tk)

				created, err := c.tenants.CreateTenant(ctx, planCreate(t, "acme", "team"))
				if err != nil {
					t.Fatalf("CreateTenant under a plan: %v", err)
				}
				wantTeamPlan(t, "CreateTenant", created.Tenant)
				read, err := c.tenants.GetTenant(ctx, "acme")
				if err != nil {
					t.Fatalf("GetTenant: %v", err)
				}
				wantTeamPlan(t, "GetTenant", read.Tenant)

				plain, err := c.tenants.CreateTenant(ctx, planCreate(t, "plain", ""))
				if err != nil {
					t.Fatalf("CreateTenant without a plan: %v", err)
				}
				if plain.Tenant.Plan != "" {
					t.Fatalf("a create that names no plan is under %q", plain.Tenant.Plan)
				}

				_, err = c.tenants.CreateTenant(ctx, planCreate(t, "globex", "none-such"))
				if !unknownPlanRefusals[tk](err) {
					t.Fatalf("CreateTenant under an unknown plan: %T %v, want an invalid argument", err, err)
				}
				wantNoTenant(t, c, "globex")
			})
			t.Run("without_set_plan", func(t *testing.T) {
				c := bootConfiguredCell(t, tk, withTeamPlan, func(*node.Node) {}, planCreatePerms...)
				ctx := c.callerCtx(t, tk)

				_, err := c.tenants.CreateTenant(ctx, planCreate(t, "acme", "team"))
				if !deniedPlan(tk, err) {
					t.Fatalf("CreateTenant under a plan without tenants:set_plan: %T %v, want permission denied", err, err)
				}
				wantNoTenant(t, c, "acme")
				if _, err := c.tenants.CreateTenant(ctx, planCreate(t, "acme", "")); err != nil {
					t.Fatalf("CreateTenant without a plan: %v", err)
				}
			})
		})
	}
}

// wantTeamPlan fails unless got has the plan "team" and all it gives.
func wantTeamPlan(t *testing.T, call string, got transport.TenantInfo) {
	t.Helper()
	if got.Plan != "team" {
		t.Errorf("%s: plan %q, want team", call, got.Plan)
	}
	q := got.Quotas
	if q == nil || q.MaxDatabases == nil || *q.MaxDatabases != 10 || q.MaxKeys == nil || *q.MaxKeys != 0 {
		t.Errorf("%s: quotas %+v, want 10 databases and no keys", call, q)
	}
	if q != nil && q.MaxUsers != nil {
		t.Errorf("%s: %d users, want the default the plan leaves", call, *q.MaxUsers)
	}
	if e := got.Entitlements; e == nil || !e.AllowDedicatedRaft || e.AllowDedicatedWAL {
		t.Errorf("%s: entitlements %+v, want a dedicated raft group and no dedicated WAL", call, e)
	}
}

// wantNoTenant reads the node's own service: a refused create left nothing.
func wantNoTenant(t *testing.T, c userClients, id string) {
	t.Helper()
	if got, err := c.node.Services().Tenant.GetTenant(boundedCtx(t), id); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("a refused create left %s: %+v, %v", id, got, err)
	}
}

// deniedPlan reports whether err is tk's permission-denied refusal.
func deniedPlan(tk transportKind, err error) bool {
	if tk == embeddedTransport {
		return errors.Is(err, auth.ErrUnauthorized)
	}
	return crossTenantRefusals[tk](err)
}

// unknownPlanRefusals is what a plan the catalogue does not have gets on each
// transport: an invalid argument, in that transport's typed form.
var unknownPlanRefusals = map[transportKind]func(error) bool{
	embeddedTransport: func(err error) bool {
		var unknown *quota.UnknownPlanError
		return errors.As(err, &unknown) && unknown.ID == "none-such"
	},
	restTransport: func(err error) bool { return requestStatus(err, http.StatusBadRequest) },
	grpcTransport: invalidArgumentStatus,
	unixTransport: invalidArgumentStatus,
	quicTransport: func(err error) bool { return requestStatus(err, int(quicwire.StatusInvalidArgument)) },
	mcpTransport:  func(err error) bool { return requestStatus(err, int(mcpwire.CodeInvalidArgument)) },
}

func invalidArgumentStatus(err error) bool {
	st, ok := grpcStatusOf(err)
	return ok && st.Code() == codes.InvalidArgument
}
