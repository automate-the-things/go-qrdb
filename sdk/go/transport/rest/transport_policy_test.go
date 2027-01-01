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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/policytest"
)

// TestRESTPolicy_EveryVerbHitsItsRoute holds each method to its route, verb,
// tenant query and body.
func TestRESTPolicy_EveryVerbHitsItsRoute(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	off := false
	doc := &abac.Policy{Kind: abac.PolicyKind, Metadata: abac.PolicyMetadata{Name: "a b"}, Spec: abac.PolicySpec{Enabled: &off}}
	echo := func(w http.ResponseWriter, r *http.Request) {
		var p abac.Policy
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		writeJSON(w, &p)
	}
	rs.handle(exactPath(http.MethodPost, "/v1/abac/policies"), echo)
	rs.handle(exactPath(http.MethodPut, "/v1/abac/policies/a b"), echo)
	rs.handle(exactPath(http.MethodGet, "/v1/abac/policies/a b"), func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("tenant_id") != "acme" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		writeJSON(w, doc)
	})
	rs.handle(exactPath(http.MethodGet, "/v1/abac/policies"), func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("tenant_id") == "empty" {
			writeJSON(w, map[string]any{"policies": nil})
			return
		}
		if q := r.URL.Query(); q.Get("page_size") == "2" && q.Get("page_token") == "tok/1" {
			writeJSON(w, map[string]any{"policies": []*abac.Policy{doc}, "next_page_token": "tok-2", "total": 7})
			return
		}
		writeJSON(w, &transport.ABACPolicyListResponse{Policies: []*abac.Policy{doc}, Total: 1})
	})
	rs.handle(exactPath(http.MethodDelete, "/v1/abac/policies/a b"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	ctx := context.Background()
	if p, err := rt.CreateABACPolicy(ctx, doc); err != nil || p.Spec.Enabled == nil || *p.Spec.Enabled {
		t.Errorf("create = %+v, %v", p, err)
	}
	if p, err := rt.GetABACPolicy(ctx, &transport.ABACPolicyRequest{TenantID: "acme", Name: "a b"}); err != nil || p.Metadata.Name != "a b" {
		t.Errorf("get = %+v, %v", p, err)
	}
	if l, err := rt.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{}); err != nil || len(l.Policies) != 1 {
		t.Errorf("list = %+v, %v", l, err)
	}
	if l, err := rt.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{TenantID: "empty"}); err != nil || l.Policies == nil {
		t.Errorf("empty list = %#v, %v, want an empty array", l, err)
	}
	if l, err := rt.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{PageSize: 2, PageToken: "tok/1"}); err != nil ||
		len(l.Policies) != 1 || l.NextPageToken != "tok-2" || l.Total != 7 {
		t.Errorf("page = %+v, %v, want the next token tok-2 and total 7", l, err)
	}
	if p, err := rt.UpdateABACPolicy(ctx, doc); err != nil || p.Metadata.Name != "a b" {
		t.Errorf("update = %+v, %v", p, err)
	}
	if err := rt.DeleteABACPolicy(ctx, &transport.ABACPolicyRequest{Name: "a b"}); err != nil {
		t.Errorf("delete: %v", err)
	}
}

// A server without policy paging answers with every policy and no total.
func TestRESTPolicy_UnpagedListNeedsServerCapability(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/abac/policies"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"policies": []*abac.Policy{{Metadata: abac.PolicyMetadata{Name: "p"}}}})
	})
	page, err := rt.ListABACPolicies(context.Background(), &transport.ABACPolicyListRequest{PageSize: 1})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("list = %+v, %v, want *transport.CapabilityUnsupportedError", page, err)
	}
}

func TestRESTPolicy_ServerRefusalIsReturned(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodDelete, "/v1/abac/policies/missing"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]string{"error": "abac policy not found"})
	})
	if err := rt.DeleteABACPolicy(context.Background(), &transport.ABACPolicyRequest{Name: "missing"}); err == nil {
		t.Fatal("a 404 must surface as an error")
	}
}

func TestRESTPolicy_QuotaRefusalIsTyped(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	svc := policytest.Capped(t)
	rs.handle(exactPath(http.MethodPost, "/v1/abac/policies"), func(w http.ResponseWriter, r *http.Request) {
		var p abac.Policy
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		stored, err := svc.CreatePolicy(r.Context(), &p)
		if err != nil {
			reason, md, _ := errclass.Refusal(err)
			w.WriteHeader(http.StatusTooManyRequests)
			writeJSON(w, transport.ErrorResponse{Error: err.Error(), Code: reason, Metadata: md})
			return
		}
		writeJSON(w, stored)
	})
	policytest.RequireTypedRefusal(t, rt.CreateABACPolicy, func(name string) *abac.Policy {
		return &abac.Policy{
			APIVersion: "abac.qrdb.io/v1",
			Kind:       abac.PolicyKind,
			Metadata:   abac.PolicyMetadata{Name: name},
			Spec: abac.PolicySpec{
				Subjects: abac.SubjectSelector{Roles: []string{"auditor"}},
				Rules:    []abac.Rule{{Name: "r", Effect: abac.EffectDeny, Actions: []string{"read"}, Resources: []string{"/secrets/**"}}},
			},
		}
	})
}

func TestRESTPolicy_NilRequestAndClosed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	ctx := context.Background()
	checks := map[string]error{}
	_, checks["create"] = rt.CreateABACPolicy(ctx, nil)
	_, checks["get"] = rt.GetABACPolicy(ctx, nil)
	_, checks["list"] = rt.ListABACPolicies(ctx, nil)
	_, checks["update"] = rt.UpdateABACPolicy(ctx, nil)
	checks["delete"] = rt.DeleteABACPolicy(ctx, nil)
	for op, err := range checks {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil): %v", op, err)
		}
	}
	_ = rt.Close()
	var ce *transport.ClosedError
	if _, err := rt.ListABACPolicies(ctx, &transport.ABACPolicyListRequest{}); !errors.As(err, &ce) {
		t.Errorf("list after close: %v", err)
	}
}
