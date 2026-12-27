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
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	principalOwner  = "tenant-a"
	principalOther  = "tenant-b"
	principalName   = "billing"
	principalCaller = "compactor"
)

// billingPolicy names the service "billing" of tenant-a as its only subject:
// it may read keys, which no role grants it, and may not delete them, which
// its own grant would let it.
func billingPolicy() *abac.Policy {
	return &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: "billing", Tenant: principalOwner},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Services: []string{principalName}},
			Rules: []abac.Rule{
				{Name: "read", Effect: abac.EffectAllow, Actions: []string{"get"}, Resources: []string{"kv"}},
				{Name: "no-delete", Effect: abac.EffectDeny, Actions: []string{"delete"}, Resources: []string{"kv"}},
			},
		},
	}
}

// principalCell is a compaction cell -- one client per tenant over one
// transport -- whose node holds billingPolicy and an audit log the test reads.
type principalCell struct {
	*compactionCell
	log *audit.RingBuffer
	// granted is each tenant's role holding the five permissions, once
	// grant gave it.
	granted map[string]string
}

func bootPrincipalCell(t *testing.T, tk transportKind) *principalCell {
	t.Helper()
	log := audit.NewRingBuffer(4096)
	return &principalCell{
		compactionCell: bootCompactionCellOn(t, tk, []node.NodeOption{node.WithABACPolicies([]*abac.Policy{billingPolicy()})}, nil, server.WithAuditLogger(log)),
		log:            log,
		granted:        map[string]string{},
	}
}

// caller is the user tenantID's client acts as.
func (c *principalCell) caller(t *testing.T, tenantID string) *user.User {
	t.Helper()
	ctx := tenant.WithTenantID(boundedCtx(t), tenantID)
	u, err := c.node.Services().User.GetUserByUsername(ctx, tenantID, principalCaller)
	if err != nil {
		t.Fatalf("GetUserByUsername in %s: %v", tenantID, err)
	}
	return u
}

// actor is the subject tenantID's calls are audited as: the user id a client
// certificate resolves to, or in process the identity principals binds.
func (c *principalCell) actor(t *testing.T, tenantID string) string {
	t.Helper()
	if !c.tk.remote() {
		return principalCaller
	}
	return strconv.FormatUint(c.caller(t, tenantID).ID, 10)
}

// grant gives tenantID's caller the five service principal permissions.
func (c *principalCell) grant(t *testing.T, tenantID string) {
	t.Helper()
	svc := c.node.Services()
	ctx := tenant.WithTenantID(boundedCtx(t), tenantID)
	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name:     "service-principals",
		TenantID: tenantID,
		Permissions: []permission.Permission{
			permission.ServicePrincipalsCreate, permission.ServicePrincipalsRead, permission.ServicePrincipalsList,
			permission.ServicePrincipalsDisable, permission.ServicePrincipalsDelete,
		},
	})
	if err != nil {
		t.Fatalf("create role in %s: %v", tenantID, err)
	}
	u := c.caller(t, tenantID)
	if _, err := svc.User.UpdateUser(ctx, &user.UpdateUserRequest{ID: u.ID, RoleIDs: append(slices.Clone(u.RoleIDs), r.ID)}); err != nil {
		t.Fatalf("grant role in %s: %v", tenantID, err)
	}
	c.granted[tenantID] = r.ID
}

// principals is tenantID's service principal client over the cell's
// transport, with the context to call it with.
func (c *principalCell) principals(t *testing.T, tenantID string) (transport.ServicePrincipalClient, context.Context) {
	t.Helper()
	ctx := boundedCtx(t)
	if !c.tk.remote() {
		roles := []string{c.roles[tenantID]}
		if id := c.granted[tenantID]; id != "" {
			roles = append(roles, id)
		}
		ctx = tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
			Subject: principalCaller, TenantID: tenantID, Roles: roles,
		}), tenantID)
	}
	return c.base[tenantID].ServicePrincipals(), ctx
}

// requireServiceCalls makes the service's own calls on tenant-a's database: a
// read, which only the policy's allow admits, and a delete, which the
// service's grant admits and the policy's deny refuses.
func (c *principalCell) requireServiceCalls(t *testing.T, when string, wantRead bool) {
	t.Helper()
	scoped, err := c.node.Client().DatabaseScoped(compactionDatabase(principalOwner))
	if err != nil {
		t.Fatal(err)
	}
	service := auth.NewServicePrincipal(principalName, principalOwner, []string{string(permission.KVDelete)})
	ctx := tenant.WithTenantID(auth.WithIdentity(boundedCtx(t), service), principalOwner)

	_, err = scoped.KV().Get(ctx, "k")
	if wantRead && err != nil {
		t.Errorf("%s: the service's read = %v, want the policy's allow", when, err)
	}
	if !wantRead && !errors.Is(err, auth.ErrUnauthorized) {
		t.Errorf("%s: the service's read = %v, want it refused", when, err)
	}
	var denied *abac.PolicyDeniedError
	if err := scoped.KV().Delete(ctx, "k"); !errors.As(err, &denied) {
		t.Errorf("%s: the service's delete = %v, want the policy's deny", when, err)
	}
}

// requireAudited holds the log to a completed record of each call tenantID's
// caller made on the principal id.
func (c *principalCell) requireAudited(t *testing.T, tenantID, id string) {
	t.Helper()
	got, actor := map[string]int{}, c.actor(t, tenantID)
	for _, ev := range c.log.Snapshot() {
		if ev.TenantID != tenantID || ev.Actor != actor || ev.Outcome != audit.OutcomeSuccess {
			continue
		}
		if ev.Resource == "service_principal:"+id || ev.Resource == "service_principal" {
			got[ev.Action]++
		}
	}
	for action, want := range map[string]int{
		// One read of the record and one of its deleted identifier; one list
		// before the delete and one after it.
		"service_principal.create": 1, "service_principal.read": 2, "service_principal.list": 2,
		"service_principal.disable": 1, "service_principal.delete": 1,
	} {
		if got[action] != want {
			t.Errorf("%d audit records of %s by %s, want %d (all: %v)", got[action], action, tenantID, want, got)
		}
	}
}

// TestServicePrincipals_OnEveryTransport drives the service principal record
// over each transport: the five verbs, the policy that names the service, the
// refusal of another tenant, and the audit record of each verb.
func TestServicePrincipals_OnEveryTransport(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootPrincipalCell(t, tk)
			owner := c.as(t, principalOwner)
			if err := owner.kv.Put(owner.ctx, "k", []byte("v")); err != nil {
				t.Fatalf("seed k: %v", err)
			}

			// Without the permission, the verb is refused and recorded.
			client, ctx := c.principals(t, principalOwner)
			if _, err := client.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName}); err == nil {
				t.Fatal("create without the permission succeeded")
			}
			actor := c.actor(t, principalOwner)
			if !slices.ContainsFunc(c.log.Snapshot(), func(ev audit.AuditEvent) bool {
				return ev.Outcome == audit.OutcomeDenied && ev.TenantID == principalOwner && ev.Actor == actor &&
					ev.Resource == string(permission.ServicePrincipalsCreate)
			}) {
				t.Error("the refused create left no audit record")
			}
			c.requireServiceCalls(t, "before the record", false)

			c.grant(t, principalOwner)
			c.grant(t, principalOther)
			client, ctx = c.principals(t, principalOwner)

			created, err := client.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName})
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if created.ID == "" || created.Kind != "svc" || created.Name != principalName || created.TenantID != principalOwner || !created.Active() {
				t.Fatalf("created = %+v", created)
			}
			c.requireServiceCalls(t, "with an active record", true)

			c.requireOtherTenantRefused(t, created.ID)

			for _, id := range []string{"list", ".", "..", ""} {
				if got, err := client.GetServicePrincipal(ctx, id); err == nil {
					t.Errorf("get of the identifier %q = %+v, want an error", id, got)
				}
			}
			if got, err := client.GetServicePrincipal(ctx, created.ID); err != nil || got.ID != created.ID || !got.Active() || got.Deleted {
				t.Fatalf("get = %+v, %v", got, err)
			}
			page, err := client.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{})
			if err != nil || page.Total != 1 || len(page.ServicePrincipals) != 1 || page.ServicePrincipals[0].ID != created.ID {
				t.Fatalf("list = %+v, %v", page, err)
			}
			if got, err := client.DisableServicePrincipal(ctx, created.ID); err != nil || got.ID != created.ID || got.Active() {
				t.Fatalf("disable = %+v, %v", got, err)
			}
			c.requireServiceCalls(t, "with a disabled record", false)
			if err := client.DeleteServicePrincipal(ctx, created.ID); err != nil {
				t.Fatalf("delete: %v", err)
			}
			c.requireServiceCalls(t, "after the delete", false)
			c.requireDeleted(t, created.ID)

			c.requireAudited(t, principalOwner, created.ID)
		})
	}
}

// requireDeleted reads tenant-a's deleted principal id: it resolves to its
// name in its own tenant and nowhere else, no list holds it, no verb changes
// it, and a new principal of the name gets another identifier.
func (c *principalCell) requireDeleted(t *testing.T, id string) {
	t.Helper()
	client, ctx := c.principals(t, principalOwner)
	got, err := client.GetServicePrincipal(ctx, id)
	if err != nil || !got.Deleted || got.Active() || got.ID != id || got.Name != principalName || got.TenantID != principalOwner || got.UpdatedAt.IsZero() {
		t.Errorf("get after delete = %+v, %v, want the name in state deleted", got, err)
	}
	if page, err := client.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{}); err != nil || page.Total != 0 {
		t.Errorf("list after delete = %+v, %v, want none", page, err)
	}
	if _, err := client.DisableServicePrincipal(ctx, id); err == nil {
		t.Error("disable of a deleted principal succeeded")
	}
	if err := client.DeleteServicePrincipal(ctx, id); err == nil {
		t.Error("second delete succeeded")
	}
	other, otherCtx := c.principals(t, principalOther)
	if got, err := other.GetServicePrincipal(otherCtx, id); err == nil {
		t.Errorf("%s resolves %s's deleted principal: %+v", principalOther, principalOwner, got)
	}
	next, err := client.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName})
	if err != nil || next.ID == id || !next.Active() {
		t.Errorf("create of the deleted one's name = %+v, %v, want a new identifier", next, err)
	}
}

// requireOtherTenantRefused has tenant-b, holding the same permissions in its
// own tenant, try each verb on tenant-a's record id. The owner's reads after
// it prove the refusals changed nothing.
func (c *principalCell) requireOtherTenantRefused(t *testing.T, id string) {
	t.Helper()
	other, ctx := c.principals(t, principalOther)
	_, getErr := other.GetServicePrincipal(ctx, id)
	_, disableErr := other.DisableServicePrincipal(ctx, id)
	_, createErr := other.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{TenantID: principalOwner, Name: "intruder"})
	_, listErr := other.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{TenantID: principalOwner})
	for verb, err := range map[string]error{
		"get": getErr, "disable": disableErr, "delete": other.DeleteServicePrincipal(ctx, id), "create": createErr, "list": listErr,
	} {
		if err == nil {
			t.Errorf("%s reached %s's service principal: %s succeeded", principalOther, principalOwner, verb)
		}
	}

	// Its own tenant serves it, so the refusals above are of the tenant and
	// not of the caller; and a name is each tenant's own.
	mine, err := other.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName})
	if err != nil || mine.TenantID != principalOther {
		t.Fatalf("create in its own tenant = %+v, %v", mine, err)
	}
	page, err := other.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{})
	if err != nil || len(page.ServicePrincipals) != 1 || page.ServicePrincipals[0].ID != mine.ID {
		t.Fatalf("list in its own tenant = %+v, %v", page, err)
	}
}
