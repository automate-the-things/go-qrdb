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

package mcp

import (
	"context"
	"errors"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/policytest"
)

// connectPolicyInProcess serves the qrdb_abac_policy_* tools of a real
// PolicyService in process and returns a connected client.
func connectPolicyInProcess(t *testing.T) *Transport {
	t.Helper()
	svc, err := service.NewPolicyService(dekStores{})
	if err != nil {
		t.Fatal(err)
	}
	return connectPolicyService(t, svc)
}

// connectPolicyService serves svc in process and returns a connected client.
func connectPolicyService(t *testing.T, svc service.PolicyServicer) *Transport {
	t.Helper()
	srv := mcpapi.NewServer(newMockKVService(), newMockAdminService(), ":0", mcpapi.WithPolicyService(svc))
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func mcpTestPolicy(name string, enabled *bool) *abac.Policy {
	return &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: name},
		Spec: abac.PolicySpec{
			Enabled:  enabled,
			Subjects: abac.SubjectSelector{Roles: []string{"auditor"}},
			Rules: []abac.Rule{{
				Name:      "deny-secrets",
				Effect:    abac.EffectDeny,
				Actions:   []string{"read"},
				Resources: []string{"/secrets/**"},
			}},
		},
	}
}

func TestPolicy_QuotaRefusalIsTyped(t *testing.T) {
	tr := connectPolicyService(t, policytest.Capped(t))
	policytest.RequireTypedRefusal(t, tr.CreateABACPolicy, func(name string) *abac.Policy { return mcpTestPolicy(name, nil) })
}

func TestPolicy_RoundTripThroughTheServerTools(t *testing.T) {
	tr := connectPolicyInProcess(t)
	ctx := context.Background()

	if p, err := tr.CreateABACPolicy(ctx, mcpTestPolicy("p", nil)); err != nil || p.Metadata.Name != "p" || p.Metadata.Created.IsZero() {
		t.Fatalf("create = %+v, %v", p, err)
	}
	if p, err := tr.GetABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"}); err != nil || p.Spec.Enabled != nil {
		t.Fatalf("get = %+v, %v", p, err)
	}
	off := false
	if p, err := tr.UpdateABACPolicy(ctx, mcpTestPolicy("p", &off)); err != nil || p.Spec.Enabled == nil || *p.Spec.Enabled {
		t.Fatalf("update = %+v, %v", p, err)
	}
	if list, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{}); err != nil || len(list.Policies) != 1 {
		t.Fatalf("list = %+v, %v", list, err)
	}
	if err := tr.DeleteABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	list, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{})
	if err != nil || list.Policies == nil || len(list.Policies) != 0 {
		t.Fatalf("list after delete = %#v, %v, want an empty array", list, err)
	}
}

// TestPolicy_ListPages lists more policies than the page size: one
// page with the total and a token, and the token returns the rest once.
func TestPolicy_ListPages(t *testing.T) {
	tr := connectPolicyInProcess(t)
	ctx := context.Background()
	for _, name := range []string{"c", "a", "b"} {
		if _, err := tr.CreateABACPolicy(ctx, mcpTestPolicy(name, nil)); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	first, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageSize: 2})
	if err != nil || len(first.Policies) != 2 || first.Policies[0].Metadata.Name != "a" || first.Policies[1].Metadata.Name != "b" ||
		first.NextPageToken == "" || first.Total != 3 {
		t.Fatalf("first page = %+v, %v; want a and b, a token and total 3", first, err)
	}
	last, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageSize: 2, PageToken: first.NextPageToken})
	if err != nil || len(last.Policies) != 1 || last.Policies[0].Metadata.Name != "c" || last.NextPageToken != "" || last.Total != 3 {
		t.Fatalf("last page = %+v, %v; want c, no token and total 3", last, err)
	}
	if _, err := tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageToken: "%%"}); err == nil {
		t.Fatal("a page token the server did not issue must be refused")
	}
}

// A server without policy paging answers with every policy and no total.
func TestPolicy_UnpagedListNeedsServerCapability(t *testing.T) {
	rec := &lifecycleToolRecorder{reply: `{"policies":[{"metadata":{"name":"p"}}]}`}
	tr := connectToolRecorder(t, rec, "qrdb_abac_policy_list")
	page, err := tr.ListABACPolicies(context.Background(), &transport.ABACPolicyListRequest{PageSize: 1})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("list = %+v, %v, want *transport.CapabilityUnsupportedError", page, err)
	}
}

func TestPolicy_RefusalsReachTheClient(t *testing.T) {
	tr := connectPolicyInProcess(t)
	ctx := context.Background()
	if _, err := tr.CreateABACPolicy(ctx, mcpTestPolicy("p", nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.CreateABACPolicy(ctx, mcpTestPolicy("p", nil)); err == nil {
		t.Error("a duplicate name must fail")
	}
	if _, err := tr.GetABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "absent"}); err == nil {
		t.Error("a missing policy must fail")
	}
	if err := tr.DeleteABACPolicy(ctx, &transport.ABACPolicyRequest{TenantID: "globex", Name: "p"}); err == nil {
		t.Error("a cross-tenant request must fail")
	}
}

func TestPolicy_NilRequestsAndClosed(t *testing.T) {
	tr := connectPolicyInProcess(t)
	ctx := context.Background()
	checks := map[string]error{}
	_, checks["create"] = tr.CreateABACPolicy(ctx, nil)
	_, checks["get"] = tr.GetABACPolicy(ctx, nil)
	_, checks["list"] = tr.ListABACPolicies(ctx, nil)
	_, checks["update"] = tr.UpdateABACPolicy(ctx, nil)
	checks["delete"] = tr.DeleteABACPolicy(ctx, nil)
	for op, err := range checks {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil): %v", op, err)
		}
	}

	unencodable := mcpTestPolicy("p", nil)
	unencodable.Spec.Subjects.Match = map[string]interface{}{"f": func() {}}
	var je *jsonEncodeError
	if _, err := tr.CreateABACPolicy(ctx, unencodable); !errors.As(err, &je) {
		t.Errorf("create of an unencodable document: %v", err)
	}

	_ = tr.Close()
	closed := map[string]error{}
	_, closed["create"] = tr.CreateABACPolicy(ctx, mcpTestPolicy("p", nil))
	_, closed["get"] = tr.GetABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"})
	_, closed["list"] = tr.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{})
	_, closed["update"] = tr.UpdateABACPolicy(ctx, mcpTestPolicy("p", nil))
	closed["delete"] = tr.DeleteABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "p"})
	for op, err := range closed {
		var ce *transport.ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s after close: %v", op, err)
		}
	}
}
