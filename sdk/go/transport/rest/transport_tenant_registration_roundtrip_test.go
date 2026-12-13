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
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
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
	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithTenantService(tenants),
		restserver.WithTenantOnboarding(onboardingFromTenant(tenants)),
		restserver.WithRegistration(reg.Service),
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return newRoundTripClient(t, "https://"+srv.Addr(), roots)
}

func TestRESTRT_TenantRegistration_SetThenGet(t *testing.T) {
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

// TestRESTRT_TenantRegistration_SystemTenantStaysInviteOnly: the system
// tenant is always invite-only (ruling 1873 item 461), so setting it open is
// refused, and its effective mode is invite_only even on an open node.
func TestRESTRT_TenantRegistration_SystemTenantStaysInviteOnly(t *testing.T) {
	tr := startTenantRegistrationServer(t, tenant.RegistrationModeOpen)
	ctx := context.Background()

	if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: tenantid.System, Mode: string(tenant.RegistrationModeOpen)}); err == nil {
		t.Fatal("SetTenantRegistration(system, open) succeeded, want a refusal")
	}
	got, err := tr.GetTenantRegistration(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("GetTenantRegistration(system): %v", err)
	}
	if got.Effective != string(tenant.RegistrationModeInviteOnly) {
		t.Fatalf("system registration = %+v, want effective invite_only", got)
	}
}

func TestRESTRT_TenantRegistration_Refusals(t *testing.T) {
	tr := startTenantRegistrationServer(t, tenant.RegistrationModeInviteOnly)
	ctx := context.Background()

	for _, mode := range []string{"sometimes", ""} {
		if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: mode}); err == nil {
			t.Fatalf("SetTenantRegistration(mode %q) succeeded, want a refusal", mode)
		}
	}
	if _, err := tr.GetTenantRegistration(ctx, "nosuchtenant"); err == nil {
		t.Fatal("GetTenantRegistration(unknown tenant) succeeded, want a refusal")
	}

	var nre *transport.NilRequestError
	if _, err := tr.SetTenantRegistration(ctx, nil); !errors.As(err, &nre) {
		t.Fatalf("SetTenantRegistration(nil): err = %v, want *NilRequestError", err)
	}
	if _, err := tr.Register(ctx, nil); !errors.As(err, &nre) {
		t.Fatalf("Register(nil): err = %v, want *NilRequestError", err)
	}
}

func TestRESTRT_TenantRegistration_Closed(t *testing.T) {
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
