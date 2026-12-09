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

package servicetest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestNewRealRegistration_OpenRegistersAndTheRestAreClosed(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	ctx := context.Background()

	res, err := reg.Service.Register(ctx, &service.RegistrationRequest{
		TenantID: servicetest.RegistrationOpenTenant, Username: "alice", CSRPEM: []byte(servicetest.RegistrationCSR(t)),
	})
	if err != nil {
		t.Fatalf("Register on the open tenant: %v", err)
	}
	if res.Pending || res.Certificate == nil || len(res.Certificate.CertPEM) == 0 {
		t.Fatalf("Register = %+v, want an active account with a certificate", res)
	}
	u, err := reg.Users.GetUserByUsername(tenant.WithTenantID(ctx, servicetest.RegistrationOpenTenant), servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != res.UserID || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}

	for _, tid := range []string{servicetest.RegistrationInviteOnlyTenant, servicetest.RegistrationUnknownTenant, servicetest.RegistrationSystemTenant} {
		_, err := reg.Service.Register(ctx, &service.RegistrationRequest{
			TenantID: tid, Username: "bob", CSRPEM: []byte(servicetest.RegistrationCSR(t)),
		})
		if !errors.Is(err, service.ErrRegistrationClosed) {
			t.Fatalf("Register on %q = %v, want ErrRegistrationClosed", tid, err)
		}
	}
}

// pendingGate makes every registration pending.
type pendingGate struct{}

func (pendingGate) AdmitRegistration(context.Context, service.RegistrationRequest) (service.RegistrationDecision, error) {
	return service.RegistrationDecision{Pending: true}, nil
}

// TestNewRealRegistration_APendingAccountIsActivatedOnlyByTheInvitationPath
// is the activation of an account a RegistrationGate left pending: InviteUser
// re-invites it (it has no cert binding) and RedeemInvitation activates it.
// There is no other activation verb.
func TestNewRealRegistration_APendingAccountIsActivatedOnlyByTheInvitationPath(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	reg.Service.WithRegistrationGate(pendingGate{})
	tid := servicetest.RegistrationOpenTenant
	ctx := tenant.WithTenantID(context.Background(), tid)

	res, err := reg.Service.Register(ctx, &service.RegistrationRequest{
		TenantID: tid, Username: "carol", CSRPEM: []byte(servicetest.RegistrationCSR(t)),
	})
	if err != nil || !res.Pending || res.Certificate != nil {
		t.Fatalf("Register behind a pending gate = %+v, %v; want a pending account and no certificate", res, err)
	}
	u, err := reg.Users.GetUserByUsername(ctx, tid, "carol")
	if err != nil || u.CanAuthenticate() || len(u.CertBindings) != 0 {
		t.Fatalf("pending account = %+v, %v; want pending with no cert binding", u, err)
	}

	inv, err := reg.Invitations.InviteUser(ctx, &service.InviteUserRequest{TenantID: tid, Username: "carol"})
	if err != nil || inv.Created || inv.UserID != res.UserID || inv.Token == "" {
		t.Fatalf("InviteUser on the pending account = %+v, %v; want a re-invitation of account %d", inv, err, res.UserID)
	}
	enrolled, err := reg.Invitations.RedeemInvitation(ctx, &service.RedeemInvitationRequest{
		TenantID: tid, Token: inv.Token, CSRPEM: []byte(servicetest.RegistrationCSR(t)),
	})
	if err != nil || enrolled == nil || len(enrolled.CertPEM) == 0 {
		t.Fatalf("RedeemInvitation = %+v, %v; want an issued certificate", enrolled, err)
	}
	u, err = reg.Users.GetUserByUsername(ctx, tid, "carol")
	if err != nil || u.ID != res.UserID || !u.CanAuthenticate() || len(u.CertBindings) != 1 {
		t.Fatalf("redeemed account = %+v, %v; want the same account, active with one cert binding", u, err)
	}

	// Once active, the account can no longer be re-invited.
	if _, err := reg.Invitations.InviteUser(ctx, &service.InviteUserRequest{TenantID: tid, Username: "carol"}); err == nil {
		t.Fatal("InviteUser on the activated account succeeded, want a refusal")
	}
}
