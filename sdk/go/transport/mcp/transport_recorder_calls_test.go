// Copyright 2026 Jeremy Hahn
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

const recordedUserJSON = `{"id":7,"username":"ada","tenantID":"t1","lifecycle":"active",` +
	`"roleBindings":[{"roleID":"reader","tenantID":"t1"}],` +
	`"factors":[{"id":"f1","factorName":"totp","createdAt":"2026-01-02T03:04:05Z"}]}`

func TestTenantRegistration_SetAndGet(t *testing.T) {
	rec := &lifecycleToolRecorder{reply: `{"tenant_id":"t1","mode":"inherit","effective":"open"}`}
	tr := connectToolRecorder(t, rec, "qrdb_tenant_set_registration", "qrdb_tenant_get_registration")
	ctx := context.Background()

	got, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "t1", Mode: "inherit"})
	if err != nil {
		t.Fatalf("SetTenantRegistration: %v", err)
	}
	if got.TenantID != "t1" || got.Mode != "inherit" || got.Effective != "open" {
		t.Errorf("SetTenantRegistration = %+v", got)
	}
	tool, args := rec.last()
	if tool != "qrdb_tenant_set_registration" || args["id"] != "t1" || args["mode"] != "inherit" {
		t.Errorf("server saw tool=%q args=%v", tool, args)
	}

	got, err = tr.GetTenantRegistration(ctx, "t1")
	if err != nil {
		t.Fatalf("GetTenantRegistration: %v", err)
	}
	if got.Effective != "open" {
		t.Errorf("GetTenantRegistration = %+v", got)
	}
	tool, args = rec.last()
	if tool != "qrdb_tenant_get_registration" || args["id"] != "t1" {
		t.Errorf("server saw tool=%q args=%v", tool, args)
	}
}

func TestTenantRegistration_Errors(t *testing.T) {
	ctx := context.Background()

	tr := connectToolRecorder(t, &lifecycleToolRecorder{reply: "not json"}, "qrdb_tenant_get_registration")
	var decErr *jsonDecodeError
	if _, err := tr.GetTenantRegistration(ctx, "t1"); !errors.As(err, &decErr) {
		t.Errorf("bad JSON: expected *jsonDecodeError, got %T: %v", err, err)
	}

	tr = connectToolRecorder(t, &lifecycleToolRecorder{toolFail: "tenant not found"}, "qrdb_tenant_get_registration")
	var reqErr *transport.RequestError
	if _, err := tr.GetTenantRegistration(ctx, "t1"); !errors.As(err, &reqErr) || reqErr.Method != "GetTenantRegistration" {
		t.Errorf("tool error: expected GetTenantRegistration *transport.RequestError, got %T: %v", err, err)
	}

	if _, err := tr.SetTenantRegistration(ctx, nil); !errors.As(err, &reqErr) || reqErr.Method != "SetTenantRegistration" {
		t.Errorf("nil request: expected SetTenantRegistration *transport.RequestError, got %T: %v", err, err)
	}

	_ = tr.Close()
	var closedErr *transport.ClosedError
	if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "t1"}); !errors.As(err, &closedErr) {
		t.Errorf("closed set: expected *transport.ClosedError, got %T: %v", err, err)
	}
	if _, err := tr.GetTenantRegistration(ctx, "t1"); !errors.As(err, &closedErr) {
		t.Errorf("closed get: expected *transport.ClosedError, got %T: %v", err, err)
	}
}

func TestActivateCalls_DecodeUser(t *testing.T) {
	rec := &lifecycleToolRecorder{reply: recordedUserJSON}
	tr := connectToolRecorder(t, rec, "qrdb_user_activate_pending", "qrdb_user_activate_with_cert_binding")
	ctx := context.Background()

	u, err := tr.ActivatePending(ctx, 7)
	if err != nil {
		t.Fatalf("ActivatePending: %v", err)
	}
	if u.ID != 7 || u.Username != "ada" || len(u.RoleBindings) != 1 || len(u.Factors) != 1 {
		t.Errorf("ActivatePending = %+v", u)
	}
	if u.RoleBindings[0].RoleID != "reader" || u.Factors[0].FactorName != "totp" {
		t.Errorf("ActivatePending bindings=%+v factors=%+v", u.RoleBindings, u.Factors)
	}
	tool, args := rec.last()
	if tool != "qrdb_user_activate_pending" || args["user_id"] != "7" {
		t.Errorf("server saw tool=%q args=%v", tool, args)
	}

	u, err = tr.ActivateWithCertBinding(ctx, 7, "ab12", 1_900_000_000)
	if err != nil {
		t.Fatalf("ActivateWithCertBinding: %v", err)
	}
	if u.ID != 7 {
		t.Errorf("ActivateWithCertBinding = %+v", u)
	}
	tool, args = rec.last()
	if tool != "qrdb_user_activate_with_cert_binding" || args["user_id"] != "7" ||
		args["thumbprint"] != "ab12" || args["not_after_unix"] != float64(1_900_000_000) {
		t.Errorf("server saw tool=%q args=%v", tool, args)
	}
}

func TestActivateCalls_Errors(t *testing.T) {
	ctx := context.Background()

	tr := connectToolRecorder(t, &lifecycleToolRecorder{reply: "not json"},
		"qrdb_user_activate_pending", "qrdb_user_activate_with_cert_binding")
	var decErr *jsonDecodeError
	if _, err := tr.ActivatePending(ctx, 7); !errors.As(err, &decErr) {
		t.Errorf("ActivatePending bad JSON: got %T: %v", err, err)
	}
	if _, err := tr.ActivateWithCertBinding(ctx, 7, "ab12", 1); !errors.As(err, &decErr) {
		t.Errorf("ActivateWithCertBinding bad JSON: got %T: %v", err, err)
	}

	tr = connectToolRecorder(t, &lifecycleToolRecorder{toolFail: "permission denied"},
		"qrdb_user_activate_pending", "qrdb_user_activate_with_cert_binding")
	if _, err := tr.ActivatePending(ctx, 7); err == nil {
		t.Error("ActivatePending: expected the tool error")
	}
	if _, err := tr.ActivateWithCertBinding(ctx, 7, "ab12", 1); err == nil {
		t.Error("ActivateWithCertBinding: expected the tool error")
	}

	_ = tr.Close()
	var closedErr *transport.ClosedError
	if _, err := tr.ActivatePending(ctx, 7); !errors.As(err, &closedErr) {
		t.Errorf("ActivatePending closed: got %T: %v", err, err)
	}
	if _, err := tr.ActivateWithCertBinding(ctx, 7, "ab12", 1); !errors.As(err, &closedErr) {
		t.Errorf("ActivateWithCertBinding closed: got %T: %v", err, err)
	}
}

func TestImportAbort(t *testing.T) {
	ctx := context.Background()
	rec := &lifecycleToolRecorder{}
	tr := connectToolRecorder(t, rec, "qrdb_batch_import_abort")

	if err := tr.ImportAbort(ctx, "s1"); err != nil {
		t.Fatalf("ImportAbort: %v", err)
	}
	if tool, args := rec.last(); tool != "qrdb_batch_import_abort" || args["session_id"] != "s1" {
		t.Errorf("server saw tool=%q args=%v", tool, args)
	}

	rec.mu.Lock()
	rec.toolFail = "unknown session"
	rec.mu.Unlock()
	if err := tr.ImportAbort(ctx, "s1"); err == nil {
		t.Error("ImportAbort: expected the tool error")
	}

	_ = tr.Close()
	var closedErr *transport.ClosedError
	if err := tr.ImportAbort(ctx, "s1"); !errors.As(err, &closedErr) {
		t.Errorf("ImportAbort closed: got %T: %v", err, err)
	}
}

func TestPermissionClient_List(t *testing.T) {
	ctx := context.Background()
	rec := &lifecycleToolRecorder{reply: `{"permissions":[{"name":"kv:put","resource":"kv","action":"put"}]}`}
	tr := connectToolRecorder(t, rec, "qrdb_permissions_catalog")

	perms, err := tr.PermissionClient().List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(perms) != 1 || perms[0].Name != "kv:put" || perms[0].Resource != "kv" || perms[0].Action != "put" {
		t.Errorf("List = %+v", perms)
	}
	if tool, _ := rec.last(); tool != "qrdb_permissions_catalog" {
		t.Errorf("server saw tool=%q", tool)
	}

	rec.mu.Lock()
	rec.reply = "not json"
	rec.mu.Unlock()
	var decErr *jsonDecodeError
	if _, err := tr.PermissionClient().List(ctx); !errors.As(err, &decErr) {
		t.Errorf("List bad JSON: got %T: %v", err, err)
	}

	rec.mu.Lock()
	rec.toolFail = "permission denied"
	rec.mu.Unlock()
	if _, err := tr.PermissionClient().List(ctx); err == nil {
		t.Error("List: expected the tool error")
	}

	_ = tr.Close()
	var closedErr *transport.ClosedError
	if _, err := tr.PermissionClient().List(ctx); !errors.As(err, &closedErr) {
		t.Errorf("List closed: got %T: %v", err, err)
	}
}
