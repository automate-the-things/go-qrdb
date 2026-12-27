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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// crossTenantPolicies has tenant-a admit the "billing" of tenant-b to read
// keys, and nothing else. The other policies would admit more if a policy of
// the principal's own tenant, a policy of the system tenant, or an entry for
// a principal of the same name elsewhere counted in tenant-a.
func crossTenantPolicies() []*abac.Policy {
	const visitor = "spiffe://" + principalOther + "/svc/" + principalName
	allow := func(name, tenantID, service string, actions ...string) *abac.Policy {
		return &abac.Policy{
			APIVersion: "abac.qrdb.io/v1",
			Kind:       abac.PolicyKind,
			Metadata:   abac.PolicyMetadata{Name: name, Tenant: tenantID},
			Spec: abac.PolicySpec{
				Subjects: abac.SubjectSelector{Services: []string{service}},
				Rules:    []abac.Rule{{Name: name, Effect: abac.EffectAllow, Actions: actions, Resources: []string{"kv"}}},
			},
		}
	}
	return []*abac.Policy{
		allow("visitor", principalOwner, visitor, "get"),
		allow("same-name-here", principalOwner, principalName, "put"),
		allow("same-name-elsewhere", principalOwner, "spiffe://tenant-c/svc/"+principalName, "put"),
		allow("own-tenant", principalOther, visitor, "get", "put"),
		allow("platform", tenantid.System, visitor, "put"),
	}
}

// serviceKV is the key-value client of database db, and the context of a call
// the service "billing" of home makes in tenantID. The service holds, in its
// own tenant, every permission the calls need.
func (c *principalCell) serviceKV(t *testing.T, home, tenantID, db string) (transport.KVClient, context.Context) {
	t.Helper()
	scoped, err := c.node.Client().DatabaseScoped(db)
	if err != nil {
		t.Fatal(err)
	}
	service := auth.NewServicePrincipal(principalName, home, []string{
		string(permission.KVGet), string(permission.KVPut), string(permission.KVDelete),
	})
	return scoped.KV(), tenant.WithTenantID(auth.WithIdentity(boundedCtx(t), service), tenantID)
}

// requireVisitor makes tenant-b's service's calls on tenant-a's database: the
// read is admitted when wantRead, and nothing else ever is.
func (c *principalCell) requireVisitor(t *testing.T, when string, wantRead bool) {
	t.Helper()
	kv, ctx := c.serviceKV(t, principalOther, principalOwner, compactionDatabase(principalOwner))
	got, err := kv.Get(ctx, "k")
	if wantRead && (err != nil || string(got) != "v") {
		t.Errorf("%s: the visitor's read = %q, %v, want tenant-a's value", when, got, err)
	}
	if !wantRead && !errors.Is(err, auth.ErrUnauthorized) {
		t.Errorf("%s: the visitor's read = %q, %v, want it refused", when, got, err)
	}
	if err := kv.Put(ctx, "k", []byte("intruder")); !errors.Is(err, auth.ErrUnauthorized) {
		t.Errorf("%s: the visitor's write = %v, want it refused", when, err)
	}
	if err := kv.Delete(ctx, "k"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Errorf("%s: the visitor's delete = %v, want it refused", when, err)
	}
}

// requireRefusedIn asserts that the service "billing" of home may not read in
// tenantID.
func (c *principalCell) requireRefusedIn(t *testing.T, home, tenantID string) {
	t.Helper()
	kv, ctx := c.serviceKV(t, home, tenantID, compactionDatabase(tenantID))
	if got, err := kv.Get(ctx, "k"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Errorf("%s's service read in %s = %q, %v, want it refused", home, tenantID, got, err)
	}
}

// visits counts the admitted reads the audit log holds for tenant-b's service
// in tenant-a: each names the principal, its own tenant and the target.
func (c *principalCell) visits() int {
	n := 0
	for _, ev := range c.log.Snapshot() {
		if ev.Actor == auth.ServicePrincipalSubjectPrefix+principalName && ev.TenantID == principalOther &&
			ev.Outcome == audit.OutcomeSuccess && ev.Resource == string(permission.KVGet) &&
			ev.Attributes["target_tenant"] == principalOwner {
			n++
		}
	}
	return n
}

// TestServicePrincipals_CrossTenantOnEveryTransport keeps the records over
// each transport and holds the calls of a service of one tenant in another to
// the target's own policy. The service's calls are made in process, the one
// way a service principal reaches a node under its own name; over the
// transport itself, tenant-b's caller is refused tenant-a's data with the
// policy in force.
func TestServicePrincipals_CrossTenantOnEveryTransport(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			log := audit.NewRingBuffer(4096)
			c := &principalCell{
				compactionCell: bootCompactionCellOn(t, tk, []node.NodeOption{node.WithABACPolicies(crossTenantPolicies())}, nil, server.WithAuditLogger(log)),
				log:            log,
				granted:        map[string]string{},
			}
			owner := c.as(t, principalOwner)
			if err := owner.kv.Put(owner.ctx, "k", []byte("v")); err != nil {
				t.Fatalf("seed k: %v", err)
			}
			c.grant(t, principalOwner)
			c.grant(t, principalOther)

			c.requireVisitor(t, "before the record", false)

			// Tenant-a's own principal of that name is not the visitor.
			host, hostCtx := c.principals(t, principalOwner)
			if _, err := host.CreateServicePrincipal(hostCtx, &transport.CreateServicePrincipalRequest{Name: principalName}); err != nil {
				t.Fatalf("create in %s: %v", principalOwner, err)
			}
			c.requireVisitor(t, "with a record in the target only", false)

			home, ctx := c.principals(t, principalOther)
			created, err := home.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName})
			if err != nil {
				t.Fatalf("create in %s: %v", principalOther, err)
			}
			if n := c.visits(); n != 0 {
				t.Errorf("%d admitted visits recorded before any was admitted", n)
			}
			c.requireVisitor(t, "with an active record", true)
			if n := c.visits(); n != 1 {
				t.Errorf("%d audit records of the visit, want 1", n)
			}

			// No policy of tenant-b names tenant-a's principal, and none of
			// tenant-a names the system tenant's or tenant-c's for a read.
			c.requireRefusedIn(t, principalOwner, principalOther)
			c.requireRefusedIn(t, tenantid.System, principalOwner)
			c.requireRefusedIn(t, "tenant-c", principalOwner)

			// The policy admits the service, not its tenant.
			visitor := c.on(t, principalOther, compactionDatabase(principalOwner))
			if got, err := visitor.kv.Get(visitor.ctx, "k"); err == nil {
				t.Errorf("%s's caller read %q from %s", principalOther, got, principalOwner)
			}

			if _, err := home.DisableServicePrincipal(ctx, created.ID); err != nil {
				t.Fatalf("disable: %v", err)
			}
			c.requireVisitor(t, "with a disabled record", false)
			if err := home.DeleteServicePrincipal(ctx, created.ID); err != nil {
				t.Fatalf("delete: %v", err)
			}
			c.requireVisitor(t, "after the delete", false)
			if n := c.visits(); n != 1 {
				t.Errorf("%d audit records of the visit at the end, want 1", n)
			}
			if got, err := owner.kv.Get(owner.ctx, "k"); err != nil || !slices.Equal(got, []byte("v")) {
				t.Errorf("tenant-a's value after the visits = %q, %v, want it unchanged", got, err)
			}
		})
	}
}
