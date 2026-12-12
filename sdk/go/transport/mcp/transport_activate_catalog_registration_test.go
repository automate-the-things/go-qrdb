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

package mcp

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestMCP_StubbedClientVerbs drives activation, the permission catalog,
// tenant registration and import abort against a stub server: each decodes
// a good reply, refuses an undecodable one, surfaces a missing tool and
// refuses on a closed transport.
func TestMCP_StubbedClientVerbs(t *testing.T) {
	good := map[string]string{
		"qrdb_user_activate_pending":           `{"id":7,"username":"dave"}`,
		"qrdb_user_activate_with_cert_binding": `{"id":7,"username":"dave"}`,
		"qrdb_permissions_catalog":             `{"permissions":[{},{}]}`,
		"qrdb_tenant_set_registration":         `{"tenant_id":"acme"}`,
		"qrdb_tenant_get_registration":         `{"tenant_id":"acme"}`,
		"qrdb_batch_import_abort":              `{}`,
	}
	bad := map[string]string{}
	for name := range good {
		bad[name] = "{"
	}
	ctx := context.Background()

	type verb struct {
		name    string
		decodes bool
		call    func(tr *Transport) error
	}
	verbs := []verb{
		{"ActivatePending", true, func(tr *Transport) error {
			u, err := tr.ActivatePending(ctx, 7)
			if err == nil && (u == nil || u.Username != "dave") {
				return errors.New("wrong user")
			}
			return err
		}},
		{"ActivateWithCertBinding", true, func(tr *Transport) error {
			u, err := tr.ActivateWithCertBinding(ctx, 7, "ab", 99)
			if err == nil && (u == nil || u.Username != "dave") {
				return errors.New("wrong user")
			}
			return err
		}},
		{"ListPermissionCatalog", true, func(tr *Transport) error {
			perms, err := rbacEndpoints{t: tr}.ListPermissionCatalog(ctx)
			if err == nil && len(perms) != 2 {
				return errors.New("wrong catalog")
			}
			return err
		}},
		{"SetTenantRegistration", true, func(tr *Transport) error {
			_, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme"})
			return err
		}},
		{"GetTenantRegistration", true, func(tr *Transport) error {
			_, err := tr.GetTenantRegistration(ctx, "acme")
			return err
		}},
		{"ImportAbort", false, func(tr *Transport) error { return tr.ImportAbort(ctx, "s1") }},
	}

	tr, cleanup := connectStubInProcess(t, good)
	defer cleanup()
	if tr.PermissionClient() == nil {
		t.Fatal("PermissionClient() = nil")
	}
	if db, err := tr.WithDatabase("app"); err != nil || db == nil {
		t.Fatalf("WithDatabase = %v, %v", db, err)
	}
	for _, v := range verbs {
		if err := v.call(tr); err != nil {
			t.Errorf("%s: %v", v.name, err)
		}
	}
	if _, err := tr.SetTenantRegistration(ctx, nil); err == nil {
		t.Error("SetTenantRegistration(nil) succeeded")
	}

	badTr, badCleanup := connectStubInProcess(t, bad)
	defer badCleanup()
	for _, v := range verbs {
		if !v.decodes {
			continue
		}
		var de *jsonDecodeError
		if err := v.call(badTr); !errors.As(err, &de) {
			t.Errorf("%s(bad reply) = %v, want jsonDecodeError", v.name, err)
		}
	}

	empty, emptyCleanup := connectStubInProcess(t, map[string]string{})
	defer emptyCleanup()
	for _, v := range verbs {
		if err := v.call(empty); err == nil {
			t.Errorf("%s(no tool) succeeded", v.name)
		}
	}

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, v := range verbs {
		var ce *transport.ClosedError
		if err := v.call(tr); !errors.As(err, &ce) {
			t.Errorf("%s(closed) = %v, want ClosedError", v.name, err)
		}
	}
}

// TestMCP_ValueDecodeError pins the value-decode error's message and that it
// unwraps to its cause.
func TestMCP_ValueDecodeError(t *testing.T) {
	cause := errors.New("bad base64")
	err := &valueDecodeError{Err: cause}
	if err.Error() == "" || !errors.Is(err, cause) {
		t.Fatalf("valueDecodeError = %q, unwraps to cause %v", err.Error(), errors.Is(err, cause))
	}
}
