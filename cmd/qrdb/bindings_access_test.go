// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// connectBindingTransport returns a ConnectionBinding whose client is
// connected over tr.
func connectBindingTransport(t *testing.T, tr transport.Transport) *ConnectionBinding {
	t.Helper()
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	conn := NewConnectionBinding(testLogger(t))
	conn.SetClient(cl)
	return conn
}

func notConnected(t *testing.T) *ConnectionBinding {
	t.Helper()
	return NewConnectionBinding(testLogger(t))
}

// --- PolicyBinding ---------------------------------------------------------

const bindingTestPolicyJSON = `{"apiVersion":"abac.qrdb.io/v1","kind":"Policy",
"metadata":{"name":"deny-secrets","priority":10},
"spec":{"subjects":{"roles":["auditor"]},
"rules":[{"name":"deny-secrets","effect":"deny","actions":["read"],"resources":["/secrets/**"]}]}}`

func bindingTestPolicy(t *testing.T) *abac.Policy {
	t.Helper()
	var p abac.Policy
	if err := json.Unmarshal([]byte(bindingTestPolicyJSON), &p); err != nil {
		t.Fatalf("decode policy: %v", err)
	}
	return &p
}

func TestPolicyBinding_NotConnected(t *testing.T) {
	b := NewPolicyBinding(testLogger(t), notConnected(t))
	_, err := b.List()
	assertNotConnected(t, err)
	_, err = b.Get("p")
	assertNotConnected(t, err)
	_, err = b.Create(bindingTestPolicy(t))
	assertNotConnected(t, err)
	_, err = b.Update("deny-secrets", bindingTestPolicy(t))
	assertNotConnected(t, err)
	assertNotConnected(t, b.Delete("p"))
}

func TestPolicyBinding_Lifecycle(t *testing.T) {
	tr, err := embedded.New(newMockKVService(), newMockAdminService(), embedded.WithPolicyService(newABACPolicyCLIService(t)))
	if err != nil {
		t.Fatal(err)
	}
	b := NewPolicyBinding(testLogger(t), connectBindingTransport(t, tr))

	list, err := b.List()
	if err != nil || list == nil || len(list) != 0 {
		t.Fatalf("empty List = %v, %v; want an empty, non-nil slice", list, err)
	}
	created, err := b.Create(bindingTestPolicy(t))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Metadata.Name != "deny-secrets" {
		t.Fatalf("Create returned %q", created.Metadata.Name)
	}
	got, err := b.Get("deny-secrets")
	if err != nil || got.Metadata.Name != "deny-secrets" {
		t.Fatalf("Get = %v, %v", got, err)
	}
	upd := bindingTestPolicy(t)
	upd.Metadata.Priority = 20
	updated, err := b.Update("deny-secrets", upd)
	if err != nil || updated.Metadata.Priority != 20 {
		t.Fatalf("Update = %v, %v", updated, err)
	}
	if list, err = b.List(); err != nil || len(list) != 1 {
		t.Fatalf("List = %d policies, %v; want 1", len(list), err)
	}
	if err := b.Delete("deny-secrets"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := b.Get("deny-secrets"); err == nil {
		t.Fatal("Get after Delete succeeded")
	}
}

func TestPolicyBinding_BadInput(t *testing.T) {
	tr, err := embedded.New(newMockKVService(), newMockAdminService(), embedded.WithPolicyService(newABACPolicyCLIService(t)))
	if err != nil {
		t.Fatal(err)
	}
	b := NewPolicyBinding(testLogger(t), connectBindingTransport(t, tr))
	var bad *InvalidInputError
	if _, err := b.Create(nil); !errors.As(err, &bad) {
		t.Fatalf("Create(nil) = %v; want InvalidInputError", err)
	}
	if _, err := b.Update("other", bindingTestPolicy(t)); !errors.As(err, &bad) {
		t.Fatalf("Update with another name = %v; want InvalidInputError", err)
	}
}

// --- RoleBinding Reconcile / Authorize ------------------------------------

type reconcileRolesTransport struct {
	*mockAuthTransport
	gotTenant string
}

func (r *reconcileRolesTransport) ReconcileBuiltInRoles(_ context.Context, req *transport.ReconcileRolesRequest) (*transport.ReconcileRolesResponse, error) {
	r.gotTenant = req.TenantID
	return &transport.ReconcileRolesResponse{
		TenantID: "acme",
		Roles:    []transport.RoleReconcileResult{{RoleID: "r1", Name: "admin", Added: []string{"kv:read"}}},
	}, nil
}

func TestRoleBinding_Reconcile(t *testing.T) {
	base, err := newMockAuthTransport()
	if err != nil {
		t.Fatal(err)
	}
	tr := &reconcileRolesTransport{mockAuthTransport: base}
	b := NewRoleBinding(testLogger(t), connectBindingTransport(t, tr))
	resp, err := b.Reconcile("acme")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if tr.gotTenant != "acme" || resp.TenantID != "acme" || len(resp.Roles) != 1 || resp.Roles[0].Added[0] != "kv:read" {
		t.Fatalf("Reconcile sent %q, got %+v", tr.gotTenant, resp)
	}
}

type fakeAuthorizer struct{ allow string }

func (f fakeAuthorizer) Authorize(_ context.Context, id *auth.Identity, resource, _ string) error {
	if resource == f.allow {
		return nil
	}
	if resource == "/broken" {
		return errors.New("store unavailable")
	}
	return auth.ErrUnauthorized
}

func TestRoleBinding_Authorize(t *testing.T) {
	tr, err := embedded.New(newMockKVService(), newMockAdminService(), embedded.WithRBACAuthorizer(fakeAuthorizer{allow: "/kv/a"}))
	if err != nil {
		t.Fatal(err)
	}
	b := NewRoleBinding(testLogger(t), connectBindingTransport(t, tr))
	id := &transport.Identity{Subject: "1001", TenantID: "acme", Roles: []string{"reader"}}

	d, err := b.Authorize(AuthorizeInput{Resource: "/kv/a", Action: "read", Identity: id})
	if err != nil || !d.Allowed || d.Reason != "" {
		t.Fatalf("allowed Authorize = %+v, %v", d, err)
	}
	d, err = b.Authorize(AuthorizeInput{Resource: "/kv/b", Action: "read", Identity: id})
	if err != nil || d.Allowed || d.Reason == "" {
		t.Fatalf("denied Authorize = %+v, %v; want a decision with a reason", d, err)
	}
	if _, err := b.Authorize(AuthorizeInput{Resource: "/broken", Action: "read", Identity: id}); err == nil {
		t.Fatal("a non-denial failure was answered as a decision")
	}
	var bad *InvalidInputError
	if _, err := b.Authorize(AuthorizeInput{Resource: "/kv/a", Action: "read"}); !errors.As(err, &bad) {
		t.Fatalf("Authorize without identity = %v; want InvalidInputError", err)
	}
}

func TestRoleBinding_AccessVerbs_NotConnected(t *testing.T) {
	b := NewRoleBinding(testLogger(t), notConnected(t))
	_, err := b.Reconcile("")
	assertNotConnected(t, err)
	_, err = b.Authorize(AuthorizeInput{Resource: "/kv", Action: "read"})
	assertNotConnected(t, err)
}

// --- CertBinding delegation policies --------------------------------------

func TestCertBinding_DelegationPolicies(t *testing.T) {
	stored := map[string]delegation.Policy{}
	fake := &fakeCertEnrollment{
		policyPutFn: func(_ context.Context, req *service.DelegationPolicyRequest) (*delegation.Policy, error) {
			p := delegation.Policy{Tenant: "acme", Principal: req.Principal, Scope: req.Scope, TTL: time.Hour}
			stored[req.Principal] = p
			return &p, nil
		},
		policyListFn: func(context.Context, string) ([]delegation.Policy, error) {
			out := make([]delegation.Policy, 0, len(stored))
			for _, p := range stored {
				out = append(out, p)
			}
			return out, nil
		},
		policyDeleteFn: func(_ context.Context, _, principal string) error {
			delete(stored, principal)
			return nil
		},
	}
	b := NewCertBinding(testLogger(t), newAuthTestConnectionBindingWithCertEnroll(t, fake))

	p, err := b.PutDelegationPolicy(transport.DelegationPolicyRequest{Principal: "svc", Scope: []string{"kv:read"}, TTL: "1h"})
	if err != nil || p.Principal != "svc" || len(p.Scope) != 1 {
		t.Fatalf("PutDelegationPolicy = %+v, %v", p, err)
	}
	list, err := b.ListDelegationPolicies()
	if err != nil || len(list) != 1 || list[0].Principal != "svc" {
		t.Fatalf("ListDelegationPolicies = %+v, %v", list, err)
	}
	if err := b.DeleteDelegationPolicy("svc"); err != nil {
		t.Fatalf("DeleteDelegationPolicy: %v", err)
	}
	list, err = b.ListDelegationPolicies()
	if err != nil || list == nil || len(list) != 0 {
		t.Fatalf("ListDelegationPolicies after delete = %+v, %v; want an empty, non-nil slice", list, err)
	}
}

func TestCertBinding_DelegationPolicies_NotConnected(t *testing.T) {
	b := NewCertBinding(testLogger(t), notConnected(t))
	_, err := b.ListDelegationPolicies()
	assertNotConnected(t, err)
	_, err = b.PutDelegationPolicy(transport.DelegationPolicyRequest{Principal: "svc"})
	assertNotConnected(t, err)
	assertNotConnected(t, b.DeleteDelegationPolicy("svc"))
}

// --- TenantBinding deleted tenants ----------------------------------------

func TestTenantBinding_ListDeletedAndReconcile(t *testing.T) {
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(retiredTenantService(t, "ta", "tb")))
	if err != nil {
		t.Fatal(err)
	}
	b := NewTenantBinding(testLogger(t), connectBindingTransport(t, tr))

	page, err := b.ListDeleted(1, "")
	if err != nil || len(page.Tenants) != 1 || page.Tenants[0].ID != "ta" || page.NextPageToken == "" {
		t.Fatalf("ListDeleted page 1 = %+v, %v", page, err)
	}
	page, err = b.ListDeleted(1, page.NextPageToken)
	if err != nil || len(page.Tenants) != 1 || page.Tenants[0].ID != "tb" {
		t.Fatalf("ListDeleted page 2 = %+v, %v", page, err)
	}
	rep, err := b.ReconcileDeleted()
	if err != nil || rep.Inspected != 2 {
		t.Fatalf("ReconcileDeleted = %+v, %v", rep, err)
	}
}

func TestTenantBinding_ReconcileDeleted_PartialFailureIsAReport(t *testing.T) {
	svc := partialReconcileCLISvc{TenantServicer: retiredTenantService(t)}
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(svc))
	if err != nil {
		t.Fatal(err)
	}
	b := NewTenantBinding(testLogger(t), connectBindingTransport(t, tr))
	rep, err := b.ReconcileDeleted()
	if err != nil {
		t.Fatalf("ReconcileDeleted: %v; want the report", err)
	}
	if len(rep.Failed) == 0 {
		t.Fatalf("report lacks the failed ids: %+v", rep)
	}
}

func TestTenantBinding_DeletedVerbs_NotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), notConnected(t))
	_, err := b.ListDeleted(0, "")
	assertNotConnected(t, err)
	_, err = b.ReconcileDeleted()
	assertNotConnected(t, err)
}

// --- UserFactorBinding -----------------------------------------------------

func TestUserFactorBinding_Lifecycle(t *testing.T) {
	tr, err := newMockUserAuthFactorTransport()
	if err != nil {
		t.Fatal(err)
	}
	b := NewUserFactorBinding(testLogger(t), connectBindingTransport(t, tr))

	added, err := b.Add(UserFactorAddInput{UserID: "1001", Type: "mtls", Label: "laptop", Credential: []byte{1, 2, 3}})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	if added.Factor.UserID != "1001" || added.Factor.ID == "" {
		t.Fatalf("Add returned %+v", added.Factor)
	}
	id := added.Factor.ID
	list, err := b.List("1001")
	if err != nil || len(list.Factors) != 1 || list.Factors[0].ID != id {
		t.Fatalf("List = %+v, %v", list, err)
	}
	got, err := b.Get(id)
	if err != nil || got.Label != "laptop" {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	relabelled, err := b.SetLabel(id, "desk")
	if err != nil || relabelled.Label != "desk" {
		t.Fatalf("SetLabel = %+v, %v", relabelled, err)
	}
	rotated, err := b.Rotate(id, UserFactorAddInput{UserID: "1001", Type: "mtls", Credential: []byte{4, 5, 6}})
	if err != nil || rotated.ID == "" || rotated.ID == id {
		t.Fatalf("Rotate = %+v, %v", rotated, err)
	}
	if err := b.Revoke(rotated.ID, true); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	extra, err := b.Add(UserFactorAddInput{UserID: "1001", Type: "fido2", Credential: []byte{7}})
	if err != nil {
		t.Fatalf("second Add: %v", err)
	}
	if err := b.Delete(extra.Factor.ID, true); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}

func TestUserFactorBinding_BadUserID(t *testing.T) {
	tr, err := newMockUserAuthFactorTransport()
	if err != nil {
		t.Fatal(err)
	}
	b := NewUserFactorBinding(testLogger(t), connectBindingTransport(t, tr))
	var bad *InvalidUserIDError
	if _, err := b.List("abc"); !errors.As(err, &bad) {
		t.Fatalf("List(abc) = %v; want InvalidUserIDError", err)
	}
	if _, err := b.Add(UserFactorAddInput{UserID: "-1", Type: "mtls"}); !errors.As(err, &bad) {
		t.Fatalf("Add(-1) = %v; want InvalidUserIDError", err)
	}
	if _, err := b.Rotate("f", UserFactorAddInput{UserID: "x"}); !errors.As(err, &bad) {
		t.Fatalf("Rotate(x) = %v; want InvalidUserIDError", err)
	}
}

func TestUserFactorBinding_NotConnected(t *testing.T) {
	b := NewUserFactorBinding(testLogger(t), notConnected(t))
	_, err := b.List("1")
	assertNotConnected(t, err)
	_, err = b.Get("f")
	assertNotConnected(t, err)
	_, err = b.Add(UserFactorAddInput{UserID: "1"})
	assertNotConnected(t, err)
	_, err = b.SetLabel("f", "l")
	assertNotConnected(t, err)
	assertNotConnected(t, b.Revoke("f", false))
	assertNotConnected(t, b.Delete("f", false))
	_, err = b.Rotate("f", UserFactorAddInput{UserID: "1"})
	assertNotConnected(t, err)
}

func TestUserFactorRecord_UserIDKeepsEveryDigit(t *testing.T) {
	rec := userFactorRecord(transport.AuthFactorRecord{ID: "f", UserID: 18446744073709551615})
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back["user_id"] != "18446744073709551615" {
		t.Fatalf("user_id on the wire = %v; want the decimal string", back["user_id"])
	}
}
