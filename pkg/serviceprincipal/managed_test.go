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

package serviceprincipal

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

const (
	roleA = "11111111-1111-4111-8111-111111111111"
	roleB = "22222222-2222-4222-8222-222222222222"
)

// as is the call of user account id of tenantID. Every account has the same name.
func as(tenantID string, id uint64) context.Context {
	return auth.WithIdentity(in(tenantID), &auth.Identity{Subject: "admin", TenantID: tenantID, UserID: id})
}

// oneLogin answers every login with itself.
type oneLogin struct {
	auth.ServiceCredentials
	login auth.ServiceLogin
}

func (o oneLogin) ServiceByCredential(context.Context, string, string, string) (auth.ServiceLogin, error) {
	return o.login, nil
}

func serviceIdentity(t *testing.T, login auth.ServiceLogin) *auth.Identity {
	t.Helper()
	id, err := auth.ForwardedServiceLogin(context.Background(), oneLogin{login: login}, login.TenantID, login.PrincipalID, login.CredentialID)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func allowRoles(context.Context, string, string, []string, []string) error { return nil }

func mustManage(t *testing.T, s Store, ctx context.Context, name string, transports ...string) *ServicePrincipal {
	t.Helper()
	p, err := s.Create(ctx, &CreateRequest{Name: name, Managed: true, Transports: transports})
	if err != nil {
		t.Fatalf("Create managed %q: %v", name, err)
	}
	return p
}

func TestManagedCreate(t *testing.T) {
	_, s := newFault(t)
	p := mustManage(t, s, as("acme", 7), "billing", "rest", "grpc", "rest")
	want := &Management{Creator: Creator{Kind: CreatorUser, TenantID: "acme", ID: "7"}, Transports: []string{"grpc", "rest"}}
	if !reflect.DeepEqual(p.Management, want) {
		t.Fatalf("management = %+v, want %+v", p.Management, want)
	}
	if got, err := s.Get(in("acme"), p.ID); err != nil || !reflect.DeepEqual(got.Management, want) {
		t.Fatalf("stored = %+v, %v", got, err)
	}
	creator := serviceIdentity(t, auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp", CredentialID: "c", Name: "n"})
	if p := mustManage(t, s, auth.WithIdentity(in("acme"), creator), "by-service"); p.Management.Creator != (Creator{Kind: CreatorService, TenantID: "acme", ID: "sp"}) || len(p.Management.Transports) != 0 {
		t.Fatalf("management = %+v, want the service as creator and no transport", p.Management)
	}
	if p := mustCreate(t, s, as("acme", 7), "plain"); p.Management != nil {
		t.Fatalf("an unmanaged principal has %+v", p.Management)
	}
	for what, ctx := range map[string]context.Context{
		"no identity": in("acme"),
		"no account":  auth.WithIdentity(in("acme"), &auth.Identity{Subject: "7", TenantID: "acme"}),
	} {
		_, err := s.Create(ctx, &CreateRequest{Name: "x", Managed: true})
		wantAs[*CreatorRequiredError](t, what, err)
	}
	for what, req := range map[string]*CreateRequest{
		"unknown transport":       {Name: "x", Managed: true, Transports: []string{"rest", "carrier-pigeon"}},
		"transports on unmanaged": {Name: "x", Transports: []string{"rest"}},
	} {
		_, err := s.Create(as("acme", 7), req)
		wantAs[*ValidationError](t, what, err)
	}
	_, err := s.GetByName(in("acme"), "x")
	wantAs[*NotFoundError](t, "a refused create's record", err)
}

func TestOnlyTheCreatorBindsRoles(t *testing.T) {
	_, s := newFault(t)
	creator := as("acme", 7)
	p := mustManage(t, s, creator, "billing", "rest")
	asked := false
	ask := func(context.Context, string, string, []string, []string) error { asked = true; return nil }

	service := serviceIdentity(t, auth.ServiceLogin{TenantID: "acme", PrincipalID: "7", CredentialID: "c", Name: "admin"})
	others := map[string]context.Context{
		"an administrator":              as("acme", 1),
		"the creator's id in another":   auth.WithIdentity(in("acme"), &auth.Identity{Subject: "admin", TenantID: "other", UserID: 7}),
		"a service of the creator's id": auth.WithIdentity(in("acme"), service),
		"a caller with no account":      auth.WithIdentity(in("acme"), &auth.Identity{Subject: "admin", TenantID: "acme"}),
		"no identity":                   in("acme"),
	}
	for who, ctx := range others {
		_, err := s.BindRole(ctx, p.ID, roleA, ask)
		wantAs[*ManagedError](t, "bind by "+who, err)
	}
	if asked {
		t.Fatal("another caller reached the role check")
	}
	got, err := s.BindRole(creator, p.ID, roleA, allowRoles)
	if err != nil || !slices.Equal(got.RoleIDs, []string{roleA}) {
		t.Fatalf("the creator's bind = %+v, %v", got, err)
	}
	for who, ctx := range others {
		_, err := s.UnbindRole(ctx, p.ID, roleA, ask)
		wantAs[*ManagedError](t, "unbind by "+who, err)
	}
	if got, err := s.Get(creator, p.ID); err != nil || !slices.Equal(got.RoleIDs, []string{roleA}) {
		t.Fatalf("after the refused writes = %+v, %v", got, err)
	}
	if got, err := s.UnbindRole(creator, p.ID, roleA, allowRoles); err != nil || len(got.RoleIDs) != 0 {
		t.Fatalf("the creator's unbind = %+v, %v", got, err)
	}
	// The creator is judged by its own tenant's records only.
	_, err = s.BindRole(as("other", 7), p.ID, roleA, allowRoles)
	wantAs[*NotFoundError](t, "bind from another tenant", err)
	_, err = s.UnbindRole(as("other", 7), p.ID, roleA, allowRoles)
	wantAs[*NotFoundError](t, "unbind from another tenant", err)
}

func TestRolesOfAnUnmanagedPrincipal(t *testing.T) {
	kv, s := newFault(t)
	ctx := as("acme", 1)
	p := mustCreate(t, s, as("acme", 7), "billing")
	var before, after []string
	record := func(_ context.Context, tenantID, roleID string, b, a []string) error {
		if tenantID != "acme" || roleID != roleB && roleID != roleA {
			t.Errorf("asked about %s in %s", roleID, tenantID)
		}
		before, after = b, a
		return nil
	}
	if _, err := s.BindRole(ctx, p.ID, roleA, record); err != nil {
		t.Fatal(err)
	}
	got, err := s.BindRole(ctx, p.ID, roleB, record)
	if err != nil || !slices.Equal(got.RoleIDs, []string{roleA, roleB}) || !slices.Equal(before, []string{roleA}) || !slices.Equal(after, []string{roleA, roleB}) {
		t.Fatalf("second bind = %+v, %v; asked %v to %v", got, err, before, after)
	}
	if got, err := s.BindRole(ctx, p.ID, roleB, record); err != nil || len(got.RoleIDs) != 2 {
		t.Fatalf("a role bound twice = %+v, %v", got, err)
	}
	if got, err := s.UnbindRole(ctx, p.ID, roleA, record); err != nil || !slices.Equal(got.RoleIDs, []string{roleB}) || !slices.Equal(after, []string{roleB}) {
		t.Fatalf("unbind = %+v, %v; asked %v to %v", got, err, before, after)
	}
	_, err = s.UnbindRole(ctx, p.ID, roleA, record)
	wantAs[*RoleNotBoundError](t, "unbind of a role not held", err)
	_, err = s.BindRole(ctx, p.ID, "admin", record)
	wantAs[*ValidationError](t, "bind of a role's name", err)
	if _, err := s.BindRole(ctx, p.ID, roleA, nil); !errors.Is(err, ErrNoRoleAuthorizer) {
		t.Fatalf("bind with no authorizer = %v", err)
	}
	refuse := func(context.Context, string, string, []string, []string) error { return errDown }
	if _, err := s.BindRole(ctx, p.ID, roleA, refuse); !errors.Is(err, errDown) {
		t.Fatalf("a bind its authorizer refuses = %v", err)
	}
	if _, err := s.UnbindRole(ctx, p.ID, roleB, refuse); !errors.Is(err, errDown) {
		t.Fatalf("an unbind its authorizer refuses = %v", err)
	}
	if got, err := s.Get(ctx, p.ID); err != nil || !slices.Equal(got.RoleIDs, []string{roleB}) {
		t.Fatalf("after the refusals = %+v, %v", got, err)
	}
	for i := 1; i < maxRoles; i++ {
		if _, err := s.BindRole(ctx, p.ID, uuid.NewString(), allowRoles); err != nil {
			t.Fatal(err)
		}
	}
	_, err = s.BindRole(ctx, p.ID, roleA, allowRoles)
	wantAs[*ValidationError](t, "bind over the bound", err)
	kv.swap = func(string) (bool, error) { return true, errDown }
	_, err = s.UnbindRole(ctx, p.ID, roleB, allowRoles)
	wantAs[*StoreError](t, "unbind with the store down", err)
}

func TestManagedGate(t *testing.T) {
	inactive := errors.New("not active")
	gate := inactive
	s, err := NewStore(kvstore.NewMemoryKVStore(), WithManagedGate(func() error { return gate }))
	if err != nil {
		t.Fatal(err)
	}
	ctx := as("acme", 7)
	if _, err := s.Create(ctx, &CreateRequest{Name: "m", Managed: true}); !errors.Is(err, inactive) {
		t.Fatalf("Create managed before activation = %v", err)
	}
	p := mustCreate(t, s, ctx, "plain")
	if _, err := s.BindRole(ctx, p.ID, roleA, allowRoles); !errors.Is(err, inactive) {
		t.Fatalf("BindRole before activation = %v", err)
	}
	gate = nil
	mustManage(t, s, ctx, "m")
	if _, err := s.BindRole(ctx, p.ID, roleA, allowRoles); err != nil {
		t.Fatal(err)
	}
}

// A record written before a principal could be managed is not managed.
func TestRecordOfAnEarlierFormIsNotManaged(t *testing.T) {
	kv, s := newFault(t)
	old := `{"id":"p1","tenantId":"acme","kind":"svc","name":"old","state":"active"}`
	if err := kv.Put(context.Background(), primaryKey("acme", "p1"), []byte(old)); err != nil {
		t.Fatal(err)
	}
	p, err := s.Get(in("acme"), "p1")
	if err != nil || p.Management != nil || p.RoleIDs != nil {
		t.Fatalf("old record = %+v, %v", p, err)
	}
	if _, err := s.BindRole(as("acme", 1), "p1", roleA, allowRoles); err != nil {
		t.Fatalf("a role bound to an old record = %v", err)
	}
}

func TestManagedLoginAndSubject(t *testing.T) {
	_, _, s := newBinding(t)
	ctx := as("acme", 7)
	p := mustManage(t, s, ctx, "billing", "rest")
	if _, err := s.BindRole(ctx, p.ID, roleA, allowRoles); err != nil {
		t.Fatal(err)
	}
	made, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	login, err := LoginLookup(s).ServiceByCredential(context.Background(), "acme", p.ID, made.CredentialID)
	if err != nil || !login.Managed || !slices.Equal(login.Transports, []string{"rest"}) || !slices.Equal(login.RoleIDs, []string{roleA}) {
		t.Fatalf("login = %+v, %v", login, err)
	}
	rec, err := NewSubjectResolver(s).ResolveService(context.Background(), "acme", "billing")
	if err != nil || rec != (abac.ServiceRecord{ID: p.ID, Active: true, Managed: true}) {
		t.Fatalf("subject = %+v, %v", rec, err)
	}
}

func TestManagedAudit(t *testing.T) {
	_, plain := newFault(t)
	log := &recorder{}
	s := WithAudit(plain, log)
	creator := as("acme", 7)
	p := mustManage(t, s, creator, "billing", "rest")
	if ev := log.events[0]; ev.Attributes["managed"] != true || !reflect.DeepEqual(ev.Attributes["transports"], []string{"rest"}) {
		t.Fatalf("create event = %+v", ev)
	}
	_, e1 := s.BindRole(creator, p.ID, roleA, allowRoles)
	_, e2 := s.UnbindRole(creator, p.ID, roleA, allowRoles)
	if err := errors.Join(e1, e2); err != nil {
		t.Fatal(err)
	}
	_, err := s.BindRole(as("acme", 1), p.ID, roleB, allowRoles)
	wantAs[*ManagedError](t, "bind by another", err)
	_, err = s.UnbindRole(creator, p.ID, roleB, allowRoles)
	wantAs[*RoleNotBoundError](t, "unbind of a role not held", err)
	want := []struct{ action, outcome, role string }{
		{AuditActionBindRole, audit.OutcomeSuccess, roleA},
		{AuditActionUnbindRole, audit.OutcomeSuccess, roleA},
		{AuditActionBindRole, audit.OutcomeDenied, roleB},
	}
	if len(log.events) != len(want)+1 {
		t.Fatalf("%d events, want %d: %+v", len(log.events), len(want)+1, log.events)
	}
	for i, ev := range log.events[1:] {
		if ev.Action != want[i].action || ev.Outcome != want[i].outcome || ev.Attributes["role_id"] != want[i].role ||
			ev.TenantID != "acme" || ev.Resource != "service_principal:"+p.ID || ev.Actor != "admin" {
			t.Fatalf("event %d = %+v, want %+v", i, ev, want[i])
		}
	}
}

func TestRevokeRole(t *testing.T) {
	kv, s := newFault(t)
	ctx := as("acme", 7)
	managed, plain := mustManage(t, s, ctx, "m"), mustCreate(t, s, ctx, "a")
	elsewhere := mustCreate(t, s, as("other", 7), "a")
	for _, id := range []string{managed.ID, plain.ID} {
		for _, role := range []string{roleA, roleB} {
			if _, err := s.BindRole(ctx, id, role, allowRoles); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := s.BindRole(as("other", 7), elsewhere.ID, roleA, allowRoles); err != nil {
		t.Fatal(err)
	}
	r, err := NewRoleRevoker(kv)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{2, 0} {
		if n, err := r.RevokeRole(context.Background(), "acme", roleA); err != nil || n != want {
			t.Fatalf("RevokeRole = %d, %v, want %d", n, err, want)
		}
	}
	for _, id := range []string{managed.ID, plain.ID} {
		if p, err := s.Get(ctx, id); err != nil || !slices.Equal(p.RoleIDs, []string{roleB}) {
			t.Fatalf("after the revoke = %+v, %v", p, err)
		}
	}
	if p, err := s.Get(as("other", 7), elsewhere.ID); err != nil || !slices.Equal(p.RoleIDs, []string{roleA}) {
		t.Fatalf("the other tenant's principal = %+v, %v", p, err)
	}
	kv.scan = errDown
	if _, err := r.RevokeRole(ctx, "acme", roleB); !errors.Is(err, errDown) {
		t.Fatalf("RevokeRole with the store down = %v", err)
	}
	kv.scan, kv.swap = nil, func(string) (bool, error) { return true, errDown }
	if _, err := r.RevokeRole(ctx, "acme", roleB); !errors.Is(err, errDown) {
		t.Fatalf("RevokeRole with writes down = %v", err)
	}
	// A principal deleted after the scan holds nothing to strip.
	kv.swap = nil
	kv.get = func(key string) error {
		kv.get = nil
		return kv.Delete(context.Background(), key)
	}
	if n, err := r.RevokeRole(ctx, "acme", roleB); err != nil || n != 1 {
		t.Fatalf("RevokeRole past a deleted principal = %d, %v", n, err)
	}
}

func TestRoleRevokerConstructors(t *testing.T) {
	if _, err := NewRoleRevoker(nil); err == nil {
		t.Error("NewRoleRevoker(nil) must fail")
	}
	if _, err := NewRoutingRoleRevoker(nil); err == nil {
		t.Error("NewRoutingRoleRevoker(nil) must fail")
	}
	r, err := NewRoutingRoleRevoker(resolver{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.RevokeRole(context.Background(), "nowhere", roleA)
	wantAs[*StoreError](t, "RevokeRole of a tenant with no store", err)
}

func TestManagedErrorTexts(t *testing.T) {
	for want, err := range map[string]error{
		"only the creator": &ManagedError{ID: "x"},
		"is created by":    &CreatorRequiredError{},
		"does not hold":    &RoleNotBoundError{RoleID: "r", PrincipalID: "x"},
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Error() = %q, want %q in it", err, want)
		}
	}
}
