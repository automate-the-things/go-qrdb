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
	"errors"
	"testing"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The tests below drive SetTenantRegistration and GetTenantRegistration
// through the real SDK client against the real server over a real tenant
// service, with a real registration service supplying the node default.

func startTenantRegistrationServer(t *testing.T, nodeDefault tenant.RegistrationMode) *Transport {
	t.Helper()
	tenants := authtest.NewTenants(t, tenantid.System, "acme")
	reg := servicetest.NewRealRegistration(t, nodeDefault)
	return startRoundTripServer(t, quicserver.WithTenantService(tenants), quicserver.WithRegistration(reg.Service))
}

func TestQUICRT_TenantRegistration_SetThenGet(t *testing.T) {
	tr := startTenantRegistrationServer(t, tenant.RegistrationModeInviteOnly)
	ctx := context.Background()

	got, err := tr.GetTenantRegistration(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenantRegistration: %v", err)
	}
	if got.TenantID != "acme" || got.Mode != string(tenant.RegistrationModeInherit) || got.Effective != string(tenant.RegistrationModeInviteOnly) {
		t.Fatalf("initial registration = %+v, want acme inherit/invite_only", got)
	}

	set, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: string(tenant.RegistrationModeOpen)})
	if err != nil {
		t.Fatalf("SetTenantRegistration: %v", err)
	}
	if set.TenantID != "acme" || set.Mode != string(tenant.RegistrationModeOpen) || set.Effective != string(tenant.RegistrationModeOpen) {
		t.Fatalf("SetTenantRegistration = %+v, want acme open/open", set)
	}
	got, err = tr.GetTenantRegistration(ctx, "acme")
	if err != nil || *got != *set {
		t.Fatalf("GetTenantRegistration after set = %+v, %v; want %+v", got, err, set)
	}
}

// TestQUICRT_TenantRegistration_SystemTenantStaysInviteOnly: the system
// tenant is always invite-only (ruling 1873 item 461), so setting it open is
// refused, and its effective mode is invite_only even on an open node.
func TestQUICRT_TenantRegistration_SystemTenantStaysInviteOnly(t *testing.T) {
	tr := startTenantRegistrationServer(t, tenant.RegistrationModeOpen)
	ctx := context.Background()

	_, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: tenantid.System, Mode: string(tenant.RegistrationModeOpen)})
	requireQUICRequestError(t, err, "tenant.SetRegistration")
	got, err := tr.GetTenantRegistration(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("GetTenantRegistration(system): %v", err)
	}
	if got.Effective != string(tenant.RegistrationModeInviteOnly) {
		t.Fatalf("system registration = %+v, want effective invite_only", got)
	}
}

func TestQUICRT_TenantRegistration_Refusals(t *testing.T) {
	tr := startTenantRegistrationServer(t, tenant.RegistrationModeInviteOnly)
	ctx := context.Background()

	_, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "sometimes"})
	requireQUICRequestError(t, err, "tenant.SetRegistration")
	_, err = tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme"})
	requireQUICRequestError(t, err, "tenant.SetRegistration")
	_, err = tr.GetTenantRegistration(ctx, "nosuchtenant")
	var absent *transport.KeyNotFoundError
	if !errors.As(err, &absent) {
		t.Fatalf("GetTenantRegistration(unknown): err = %v, want *KeyNotFoundError", err)
	}

	_, err = tr.SetTenantRegistration(ctx, nil)
	var nre *transport.NilRequestError
	if !errors.As(err, &nre) {
		t.Fatalf("SetTenantRegistration(nil): err = %v, want *NilRequestError", err)
	}
	_, err = tr.Register(ctx, nil)
	if !errors.As(err, &nre) {
		t.Fatalf("Register(nil): err = %v, want *NilRequestError", err)
	}
}

func TestQUICRT_TenantRegistration_Closed(t *testing.T) {
	tr := startTenantRegistrationServer(t, tenant.RegistrationModeInviteOnly)
	_ = tr.Close()
	ctx := context.Background()

	calls := map[string]func() error{
		"SetTenantRegistration": func() error {
			_, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"})
			return err
		},
		"GetTenantRegistration": func() error { _, err := tr.GetTenantRegistration(ctx, "acme"); return err },
		"Register": func() error {
			_, err := tr.Register(ctx, &transport.RegisterRequest{TenantID: "acme", Username: "alice"})
			return err
		},
	}
	for method, call := range calls {
		var ce *transport.ClosedError
		if err := call(); !errors.As(err, &ce) {
			t.Fatalf("%s after Close: err = %v, want *ClosedError", method, err)
		}
	}
}
