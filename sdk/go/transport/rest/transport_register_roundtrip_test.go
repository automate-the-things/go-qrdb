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
	"strings"
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The Register tests below drive Register through the real SDK client against the
// real server over a real registration service.

func TestRESTRT_Register_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	tr := startRegisterServer(t, reg.Service)
	res, err := tr.Register(context.Background(), &transport.RegisterRequest{
		TenantID: servicetest.RegistrationOpenTenant, Username: "alice", Email: "alice@example.com",
		Name: "Alice", CSRPEM: servicetest.RegistrationCSR(t),
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if res.Username != "alice" || res.TenantID != servicetest.RegistrationOpenTenant || res.Pending ||
		res.Certificate == nil || res.Certificate.CertPEM == "" || res.Certificate.UserID != res.UserID {
		t.Fatalf("Register = %+v, want an active account with a certificate", res)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != res.UserID || u.Email != "alice@example.com" || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}
}

func TestRESTRT_Register_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen)
	tr := startRegisterServer(t, reg.Service)
	register := func(tenantID string) error {
		_, err := tr.Register(context.Background(), &transport.RegisterRequest{
			TenantID: tenantID, Username: "alice", CSRPEM: servicetest.RegistrationCSR(t),
		})
		return err
	}
	inviteOnly := register(servicetest.RegistrationInviteOnlyTenant)
	unknown := register(servicetest.RegistrationUnknownTenant)
	if inviteOnly == nil || !strings.Contains(inviteOnly.Error(), "registration is closed") {
		t.Fatalf("invite_only: err = %v, want the registration-closed refusal", inviteOnly)
	}
	if unknown == nil || inviteOnly.Error() != unknown.Error() {
		t.Fatalf("invite_only = %v, unknown = %v; want the same answer", inviteOnly, unknown)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationInviteOnlyTenant)
	if u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationInviteOnlyTenant, "alice"); err == nil {
		t.Fatalf("invite_only tenant has account %+v after a refused Register", u)
	}
}

// startRegisterServer is a real REST server over TLS serving reg as its
// registration service, and an SDK client connected to it.
func startRegisterServer(t *testing.T, reg service.RegistrationServicer) *Transport {
	t.Helper()
	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithRegistration(reg),
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return newRoundTripClient(t, "https://"+srv.Addr(), roots)
}
