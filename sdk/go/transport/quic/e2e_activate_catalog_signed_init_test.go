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

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestE2E_ActivateUser pins both activation verbs: each sends the user (and
// binding) on its route, decodes the reply, refuses an undecodable reply,
// surfaces a server error and refuses on a closed transport.
func TestE2E_ActivateUser(t *testing.T) {
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	srv.SetResponder("user.ActivatePending", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, userJSON(&userWireResponse{ID: 7, Username: "dave"})
	})
	srv.SetResponder("user.ActivateWithCertBinding", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, userJSON(&userWireResponse{ID: 7, Username: "dave"})
	})

	if u, err := tr.ActivatePending(ctx, 7); err != nil || u.ID != 7 {
		t.Fatalf("ActivatePending = %+v, %v", u, err)
	}
	var pending activatePendingWireRequest
	if err := json.Unmarshal(srv.LastRequest("user.ActivatePending").Payload, &pending); err != nil || pending.UserID != 7 {
		t.Fatalf("ActivatePending sent %+v (%v)", pending, err)
	}
	if u, err := tr.ActivateWithCertBinding(ctx, 7, "ab", 99); err != nil || u.Username != "dave" {
		t.Fatalf("ActivateWithCertBinding = %+v, %v", u, err)
	}
	var bind addCertBindingWireRequest
	if err := json.Unmarshal(srv.LastRequest("user.ActivateWithCertBinding").Payload, &bind); err != nil || bind.UserID != 7 || bind.Thumbprint != "ab" || bind.NotAfterUnix != 99 {
		t.Fatalf("ActivateWithCertBinding sent %+v (%v)", bind, err)
	}

	calls := map[string]func() error{
		"ActivatePending":         func() error { _, err := tr.ActivatePending(ctx, 7); return err },
		"ActivateWithCertBinding": func() error { _, err := tr.ActivateWithCertBinding(ctx, 7, "ab", 0); return err },
	}

	srv.SetResponder("user.ActivatePending", func(_ []byte) (uint16, []byte) { return wire.StatusOK, []byte("{") })
	srv.SetResponder("user.ActivateWithCertBinding", func(_ []byte) (uint16, []byte) { return wire.StatusOK, []byte("{") })
	for name, call := range calls {
		var ue *UnmarshalError
		var re *transport.RequestError
		if err := call(); !errors.As(err, &ue) || !errors.As(err, &re) || re.Method != name {
			t.Errorf("%s(bad reply) = %v, want a RequestError naming it carrying UnmarshalError", name, err)
		}
	}

	serverErr(srv, "user.ActivatePending", "boom")
	serverErr(srv, "user.ActivateWithCertBinding", "boom")
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: want the server's error", name)
		}
	}

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for name, call := range calls {
		var ce *transport.ClosedError
		if err := call(); !errors.As(err, &ce) {
			t.Errorf("%s(closed) = %v, want ClosedError", name, err)
		}
	}
}

// TestE2E_PermissionCatalog pins that the permission client lists the
// catalog, refuses an undecodable reply, surfaces a server error and refuses
// on a closed transport.
func TestE2E_PermissionCatalog(t *testing.T) {
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	if tr.PermissionClient() == nil {
		t.Fatal("PermissionClient() = nil")
	}
	ep := rbacEndpoints{t: tr}

	srv.SetResponder("role.ListPermissionCatalog", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte(`{"permissions":[{},{}]}`)
	})
	if perms, err := ep.ListPermissionCatalog(ctx); err != nil || len(perms) != 2 {
		t.Fatalf("ListPermissionCatalog = %v, %v", perms, err)
	}

	srv.SetResponder("role.ListPermissionCatalog", func(_ []byte) (uint16, []byte) { return wire.StatusOK, []byte("{") })
	var ue *UnmarshalError
	if _, err := ep.ListPermissionCatalog(ctx); !errors.As(err, &ue) {
		t.Errorf("ListPermissionCatalog(bad reply) = %v, want UnmarshalError", err)
	}

	serverErr(srv, "role.ListPermissionCatalog", "boom")
	if _, err := ep.ListPermissionCatalog(ctx); err == nil {
		t.Error("ListPermissionCatalog: want the server's error")
	}

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var ce *transport.ClosedError
	if _, err := ep.ListPermissionCatalog(ctx); !errors.As(err, &ce) {
		t.Errorf("ListPermissionCatalog(closed) = %v, want ClosedError", err)
	}
}

// TestE2E_TenantBarrierSignedInit pins both signed-init verbs: each decodes
// its reply, wraps a server error and an undecodable reply as a RequestError
// naming the verb, and refuses on a closed transport.
func TestE2E_TenantBarrierSignedInit(t *testing.T) {
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	srv.SetResponder("tenant.BarrierSignedInitBegin", func(_ []byte) (uint16, []byte) { return wire.StatusOK, []byte(`{}`) })
	srv.SetResponder("tenant.BarrierSignedInitComplete", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte(`{"tenant_id":"acme","threshold":2}`)
	})

	if _, err := tr.TenantBarrierSignedInitBegin(ctx, &transport.TenantBarrierSignedInitBeginRequest{}); err != nil {
		t.Fatalf("TenantBarrierSignedInitBegin: %v", err)
	}
	if _, err := tr.TenantBarrierSignedInitComplete(ctx, &transport.TenantBarrierSignedInitCompleteRequest{}); err != nil {
		t.Fatalf("TenantBarrierSignedInitComplete: %v", err)
	}

	calls := map[string]func() error{
		"TenantBarrierSignedInitBegin": func() error {
			_, err := tr.TenantBarrierSignedInitBegin(ctx, &transport.TenantBarrierSignedInitBeginRequest{})
			return err
		},
		"TenantBarrierSignedInitComplete": func() error {
			_, err := tr.TenantBarrierSignedInitComplete(ctx, &transport.TenantBarrierSignedInitCompleteRequest{})
			return err
		},
	}
	expectRequestError := func(what string) {
		t.Helper()
		for name, call := range calls {
			var re *transport.RequestError
			if err := call(); !errors.As(err, &re) || re.Method != name {
				t.Errorf("%s(%s) = %v, want a RequestError naming it", name, what, err)
			}
		}
	}

	srv.SetResponder("tenant.BarrierSignedInitBegin", func(_ []byte) (uint16, []byte) { return wire.StatusOK, []byte("[") })
	srv.SetResponder("tenant.BarrierSignedInitComplete", func(_ []byte) (uint16, []byte) { return wire.StatusOK, []byte("[") })
	expectRequestError("bad reply")

	serverErr(srv, "tenant.BarrierSignedInitBegin", "boom")
	serverErr(srv, "tenant.BarrierSignedInitComplete", "boom")
	expectRequestError("server error")

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var ce *transport.ClosedError
	if _, err := tr.TenantBarrierSignedInitBegin(ctx, &transport.TenantBarrierSignedInitBeginRequest{}); !errors.As(err, &ce) {
		t.Errorf("TenantBarrierSignedInitBegin(closed) = %v, want ClosedError", err)
	}
}
