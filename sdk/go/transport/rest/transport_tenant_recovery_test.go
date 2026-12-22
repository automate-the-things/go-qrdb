// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRESTTenantBarrierRecovery_EveryCallHitsItsRoute pins that every tenant
// recovery verb reaches its route under the tenant's barrier and decodes the
// server's reply.
func TestRESTTenantBarrierRecovery_EveryCallHitsItsRoute(t *testing.T) {
	rt, wr := newWireRecorder(t)
	wr.reply(http.MethodPost, "/v1/tenants/acme/barrier/recovery/officers", &transport.OfficerRegisterResponse{CertPEM: "cert"})
	wr.reply(http.MethodGet, "/v1/tenants/acme/barrier/recovery/officers", map[string]any{"officers": []*transport.OfficerStatus{{Username: "rec-1"}}})
	wr.reply(http.MethodPost, "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/begin", &transport.ShareClaimBeginResponse{NonceHex: "ff"})
	wr.reply(http.MethodPost, "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/complete", &transport.ShareClaimCompleteResponse{ShareIndex: 3})
	wr.reply(http.MethodPost, "/v1/tenants/acme/barrier/recovery/generate", &transport.BarrierRecoveryKeysResponse{Threshold: 2, Total: 3, ShareCount: 3})
	ctx := context.Background()

	if r, err := rt.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "rec-1"}); err != nil || r.CertPEM != "cert" {
		t.Fatalf("TenantBarrierRecoveryOfficerRegister = %+v, %v", r, err)
	}
	assertCall(t, wr.last(t), http.MethodPost, "/v1/tenants/acme/barrier/recovery/officers")

	officers, err := rt.TenantBarrierRecoveryOfficerList(ctx, "acme")
	if err != nil || len(officers) != 1 || officers[0].Username != "rec-1" {
		t.Fatalf("TenantBarrierRecoveryOfficerList = %+v, %v", officers, err)
	}
	assertCall(t, wr.last(t), http.MethodGet, "/v1/tenants/acme/barrier/recovery/officers")

	if r, err := rt.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "rec-1"}); err != nil || r.NonceHex != "ff" {
		t.Fatalf("TenantBarrierRecoveryShareClaimBegin = %+v, %v", r, err)
	}
	assertCall(t, wr.last(t), http.MethodPost, "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/begin")

	if r, err := rt.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "rec-1"}); err != nil || r.ShareIndex != 3 {
		t.Fatalf("TenantBarrierRecoveryShareClaimComplete = %+v, %v", r, err)
	}
	assertCall(t, wr.last(t), http.MethodPost, "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/complete")

	if r, err := rt.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2}); err != nil || r.Threshold != 2 || r.Total != 3 {
		t.Fatalf("TenantBarrierRecoveryGenerate = %+v, %v", r, err)
	}
	assertCall(t, wr.last(t), http.MethodPost, "/v1/tenants/acme/barrier/recovery/generate")
}

// TestRESTTenantBarrierRecovery_Refusals pins that a nil request or an empty
// tenant is refused before any request leaves, that a server refusal comes
// back as an error, and that a closed transport refuses the list.
func TestRESTTenantBarrierRecovery_Refusals(t *testing.T) {
	rt, wr := newWireRecorder(t)
	ctx := context.Background()
	noTenant := map[string]func() error{
		"Register nil": func() error { _, err := rt.TenantBarrierRecoveryOfficerRegister(ctx, nil); return err },
		"Register empty": func() error {
			_, err := rt.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{})
			return err
		},
		"List empty":        func() error { _, err := rt.TenantBarrierRecoveryOfficerList(ctx, ""); return err },
		"ClaimBegin nil":    func() error { _, err := rt.TenantBarrierRecoveryShareClaimBegin(ctx, nil); return err },
		"ClaimComplete nil": func() error { _, err := rt.TenantBarrierRecoveryShareClaimComplete(ctx, nil); return err },
		"Generate nil":      func() error { _, err := rt.TenantBarrierRecoveryGenerate(ctx, nil); return err },
		"Generate no tenant": func() error {
			_, err := rt.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{Threshold: 2})
			return err
		},
	}
	for name, call := range noTenant {
		var empty *emptyTenantIDError
		if err := call(); !errors.As(err, &empty) {
			t.Errorf("%s = %v, want emptyTenantIDError", name, err)
		}
	}
	if wr.count() != 0 {
		t.Errorf("%d requests left without a tenant", wr.count())
	}

	if _, err := rt.TenantBarrierRecoveryOfficerList(ctx, "acme"); err == nil {
		t.Error("TenantBarrierRecoveryOfficerList: want the server's refusal")
	}
	if _, err := rt.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2}); err == nil {
		t.Error("TenantBarrierRecoveryGenerate: want the server's refusal")
	}
	rt.closed.Store(true)
	assertAllClosed(t, map[string]func() error{
		"List": func() error { _, err := rt.TenantBarrierRecoveryOfficerList(ctx, "acme"); return err },
		"Register": func() error {
			_, err := rt.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme"})
			return err
		},
	})
}

// TestRESTActivateUser pins both activation verbs: each hits its route under
// the user, decodes the reply, maps a 404 to UserNotFoundError and refuses on
// a closed transport.
func TestRESTActivateUser(t *testing.T) {
	rt, wr := newWireRecorder(t)
	wr.reply(http.MethodPost, "/users/7/activate", &transport.User{ID: 7, Username: "dave"})
	wr.reply(http.MethodPost, "/users/7/activate-with-cert-binding", &transport.User{ID: 7, Username: "dave"})
	ctx := context.Background()

	if u, err := rt.ActivatePending(ctx, 7); err != nil || u.ID != 7 {
		t.Fatalf("ActivatePending = %+v, %v", u, err)
	}
	assertCall(t, wr.last(t), http.MethodPost, "/users/7/activate")

	if u, err := rt.ActivateWithCertBinding(ctx, 7, "ab", 99); err != nil || u.Username != "dave" {
		t.Fatalf("ActivateWithCertBinding = %+v, %v", u, err)
	}
	call := wr.last(t)
	assertCall(t, call, http.MethodPost, "/users/7/activate-with-cert-binding")
	if call.Body["thumbprint"] != "ab" || call.Body["not_after_unix"] != float64(99) {
		t.Errorf("ActivateWithCertBinding body = %v", call.Body)
	}

	missing := map[string]func() error{
		"ActivatePending":         func() error { _, err := rt.ActivatePending(ctx, 8); return err },
		"ActivateWithCertBinding": func() error { _, err := rt.ActivateWithCertBinding(ctx, 8, "ab", 0); return err },
	}
	for name, call := range missing {
		var nf *transport.UserNotFoundError
		if err := call(); !errors.As(err, &nf) || nf.ID != 8 {
			t.Errorf("%s(unknown user) = %v, want UserNotFoundError for 8", name, err)
		}
	}

	rt.closed.Store(true)
	assertAllClosed(t, missing)
}

// TestRESTPermissionCatalog pins that the permission client lists the
// catalog from its route, surfaces a server refusal and refuses when closed.
func TestRESTPermissionCatalog(t *testing.T) {
	rt, wr := newWireRecorder(t)
	ctx := context.Background()
	if _, err := (rbacEndpoints{t: rt}).ListPermissionCatalog(ctx); err == nil {
		t.Error("ListPermissionCatalog: want the server's refusal")
	}
	wr.reply(http.MethodGet, "/permissions/catalog", map[string]any{"permissions": []transport.PermissionInfo{{}, {}}})
	perms, err := (rbacEndpoints{t: rt}).ListPermissionCatalog(ctx)
	if err != nil || len(perms) != 2 {
		t.Fatalf("ListPermissionCatalog = %+v, %v", perms, err)
	}
	assertCall(t, wr.last(t), http.MethodGet, "/permissions/catalog")
	rt.closed.Store(true)
	assertAllClosed(t, map[string]func() error{
		"ListPermissionCatalog": func() error { _, err := (rbacEndpoints{t: rt}).ListPermissionCatalog(ctx); return err },
	})
}

// TestRESTTrustAnchors_Refusals pins that the trust-anchor verbs surface a
// server refusal and refuse on a closed transport.
func TestRESTTrustAnchors_Refusals(t *testing.T) {
	rt, _ := newWireRecorder(t)
	ctx := context.Background()
	calls := map[string]func() error{
		"AddTrustAnchors": func() error {
			_, err := rt.AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{TenantID: "acme"})
			return err
		},
		"ListTrustAnchors":  func() error { _, err := rt.ListTrustAnchors(ctx, "acme"); return err },
		"RemoveTrustAnchor": func() error { return rt.RemoveTrustAnchor(ctx, "acme", "fp") },
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: want the server's refusal", name)
		}
	}
	rt.closed.Store(true)
	assertAllClosed(t, calls)
}
