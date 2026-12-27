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

package conformance

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// principalAdmin is a second user of the vault, with every permission the
// creator of a managed principal holds.
const principalAdmin = "administrator"

// The two refusals of a managed principal that proved who it is.
const (
	noRole         = "cannot get on kv"
	otherTransport = "is not accepted on transport"
)

// managerPermissions is what the creator of a managed principal calls with.
func managerPermissions() []permission.Permission {
	return append(principalPermissions(), permission.RolesAssign, permission.RolesUnassign, permission.TrustAnchorsAdd)
}

// manager is tenantID's service principal client with a context whose
// identity has an account, which the creator of a managed principal needs.
func (c *principalCell) manager(t *testing.T, tenantID string) (transport.ServicePrincipalClient, context.Context) {
	t.Helper()
	client, ctx := c.principals(t, tenantID)
	if id := auth.IdentityFromContext(ctx); id != nil {
		id.UserID = c.caller(t, tenantID).ID
	}
	return client, ctx
}

// administrator adds principalAdmin to the vault with the roles of the
// vault's caller, and returns its client.
func (c *principalCell) administrator(t *testing.T) (transport.ServicePrincipalClient, context.Context) {
	t.Helper()
	ctx := boundedCtx(t)
	roles := []string{c.roles[principalVault], c.granted[principalVault]}
	u, err := c.node.Services().User.CreateUser(tenant.WithTenantID(ctx, principalVault), &user.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: principalAdmin, TenantID: principalVault, RoleIDs: roles,
	})
	if err != nil {
		t.Fatalf("create %s: %v", principalAdmin, err)
	}
	if c.tk.remote() {
		return dialAsUser(t, c.tk, c.node, c.ca, principalVault, principalAdmin, u.ID).ServicePrincipals(), ctx
	}
	return c.node.Client().ServicePrincipals(), tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
		Subject: principalAdmin, UserID: u.ID, TenantID: principalVault, Roles: roles,
	}), principalVault)
}

// requireDenied holds the log to a denied record that names the principal id.
func (c *principalCell) requireDenied(t *testing.T, what, id string) {
	t.Helper()
	if !slices.ContainsFunc(c.log.Snapshot(), func(ev audit.AuditEvent) bool {
		return ev.TenantID == principalVault && ev.Outcome == audit.OutcomeDenied && ev.Resource == "service_principal:"+id
	}) {
		t.Errorf("%s left no denied audit record of %s", what, id)
	}
}

// TestManagedServicePrincipals_OnEveryTransport creates a managed principal
// over each transport and requires that only its creator changes its roles,
// that a policy naming it gives it nothing, and that it logs in only on the
// transport its creator named.
func TestManagedServicePrincipals_OnEveryTransport(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCredentialCell(t, tk)
			owner := c.as(t, principalVault)
			if err := owner.kv.Put(owner.ctx, "k", []byte("v")); err != nil {
				t.Fatalf("seed k: %v", err)
			}
			for _, id := range []string{principalVault, principalOther} {
				c.grant(t, id, managerPermissions()...)
			}
			reader, err := c.node.Services().Role.CreateRole(tenant.WithTenantID(boundedCtx(t), principalVault), &role.CreateRoleRequest{
				Name: "reader", TenantID: principalVault, Permissions: []permission.Permission{permission.KVGet},
			})
			if err != nil {
				t.Fatalf("create the reader role: %v", err)
			}
			creator, ctx := c.manager(t, principalVault)
			ca, issuer := c.authority(t, principalVault)

			named, others := string(tk), slices.DeleteFunc(auth.ServiceTransports(), func(n string) bool { return n == string(tk) })
			if !tk.remote() {
				named = auth.ServiceTransports()[0]
			}
			create := func(name string, transports ...string) *transport.ServicePrincipal {
				t.Helper()
				p, err := creator.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: name, Managed: true, Transports: transports})
				if err != nil {
					t.Fatalf("create %s: %v", name, err)
				}
				if p.Management == nil || !slices.Equal(p.Management.Transports, transports) || p.Management.Creator.TenantID != principalVault {
					t.Fatalf("created %s = %+v", name, p)
				}
				if _, err := creator.BindServicePrincipalCertificate(ctx, &transport.BindServicePrincipalCertificateRequest{
					ID: p.ID, Issuer: issuer, Name: name + "-job",
				}); err != nil {
					t.Fatalf("bind a certificate to %s: %v", name, err)
				}
				return p
			}
			if _, err := creator.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{
				Name: "nowhere", Managed: true, Transports: []string{"carrier-pigeon"},
			}); err == nil {
				t.Error("a transport this server does not have was accepted")
			}
			p, elsewhere := create(principalName, named), create("reports", others...)

			// The vault's policy lets the service "billing" read, and that
			// gives a managed principal nothing.
			c.requireManagedRead(t, ca, principalWorkload, "the policy's allow alone", noRole)

			// The administrator holds every permission the creator holds, and
			// tenant-b's caller has the creator's name.
			admin, adminCtx := c.administrator(t)
			namesake, namesakeCtx := c.manager(t, principalOther)
			if _, err := admin.BindServicePrincipalRole(adminCtx, p.ID, reader.ID); err == nil {
				t.Error("an administrator bound a role to a principal it did not create")
			}
			c.requireDenied(t, "the administrator's bind", p.ID)
			if _, err := namesake.BindServicePrincipalRole(namesakeCtx, p.ID, reader.ID); err == nil {
				t.Error("another tenant's caller of the creator's name bound a role")
			}
			if got, err := creator.GetServicePrincipal(ctx, p.ID); err != nil || len(got.RoleIDs) != 0 {
				t.Fatalf("after the refused binds = %+v, %v, want no role", got, err)
			}

			for _, id := range []string{p.ID, elsewhere.ID} {
				if got, err := creator.BindServicePrincipalRole(ctx, id, reader.ID); err != nil || !slices.Equal(got.RoleIDs, []string{reader.ID}) {
					t.Fatalf("the creator's bind to %s = %+v, %v", id, got, err)
				}
			}
			c.requireManagedRead(t, ca, principalWorkload, "with the creator's role", "")
			c.requireManagedRead(t, ca, "reports-job", "on a transport its creator did not name", otherTransport)
			if tk.remote() && !slices.ContainsFunc(c.log.Snapshot(), func(ev audit.AuditEvent) bool {
				return ev.TenantID == principalVault && ev.Outcome == audit.OutcomeDenied &&
					ev.Attributes["service_principal_id"] == elsewhere.ID && ev.Attributes["transport"] == string(tk)
			}) {
				t.Error("the login on another transport left no denied audit record")
			}

			if _, err := admin.UnbindServicePrincipalRole(adminCtx, p.ID, reader.ID); err == nil {
				t.Error("an administrator unbound a role of a principal it did not create")
			}
			if _, err := namesake.UnbindServicePrincipalRole(namesakeCtx, p.ID, reader.ID); err == nil {
				t.Error("another tenant's caller of the creator's name unbound a role")
			}
			c.requireManagedRead(t, ca, principalWorkload, "after the refused unbinds", "")
			if got, err := creator.UnbindServicePrincipalRole(ctx, p.ID, reader.ID); err != nil || len(got.RoleIDs) != 0 {
				t.Fatalf("the creator's unbind = %+v, %v", got, err)
			}
			c.requireManagedRead(t, ca, principalWorkload, "after the creator's unbind", noRole)

			// An unmanaged principal's roles are any permitted caller's.
			open, err := creator.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "open"})
			if err != nil || open.Management != nil {
				t.Fatalf("create an unmanaged principal = %+v, %v", open, err)
			}
			if got, err := admin.BindServicePrincipalRole(adminCtx, open.ID, reader.ID); err != nil || !slices.Equal(got.RoleIDs, []string{reader.ID}) {
				t.Errorf("the administrator's bind to an unmanaged principal = %+v, %v", got, err)
			}
		})
	}
}

// requireManagedRead logs the workload in with its certificate and reads a
// key of the vault, which refusal, when it is not empty, is the answer to. In
// process no service logs in, and it does nothing.
func (c *principalCell) requireManagedRead(t *testing.T, ca *qrdbdharness.CA, workload, when, refusal string) {
	t.Helper()
	if !c.tk.remote() {
		return
	}
	err := c.readWithCertificate(t, ca, principalVault, workload)
	if refusal == "" && err != nil {
		t.Errorf("%s: %s's read = %v, want it served", when, workload, err)
	}
	if refusal != "" && (err == nil || !strings.Contains(err.Error(), refusal)) {
		t.Errorf("%s: %s's read = %v, want it refused with %q", when, workload, err, refusal)
	}
}
