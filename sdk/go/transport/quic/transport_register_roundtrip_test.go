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

package quic

import (
	"context"
	"strings"
	"testing"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The Register tests below drive Register through the real SDK client against the
// real server over a real registration service.

func TestQUICRT_Register_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	tr := startRoundTripServer(t, quicserver.WithRegistration(reg.Service))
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

func TestQUICRT_Register_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen)
	tr := startRoundTripServer(t, quicserver.WithRegistration(reg.Service))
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
