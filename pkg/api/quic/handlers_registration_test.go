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

	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// quicRegisterAnswer is what the server writes back for one Register: the
// handler's payload, or the status and payload of its refusal.
type quicRegisterAnswer struct {
	out    []byte
	err    error
	status uint16
	body   string
}

// registerOverQUIC runs a Register for username in tenantID through the
// handler the server dispatches user.Register to, with the context of an
// unauthenticated caller, and maps a refusal as the server writes it.
func registerOverQUIC(t *testing.T, srv *Server, tenantID, username string) quicRegisterAnswer {
	t.Helper()
	method := publicverbs.Table[publicverbs.VerbRegister].QUIC
	if !srv.methodPerms.IsPublic(method) {
		t.Fatalf("%s is not a public method", method)
	}
	handler, ok := srv.handlers[method]
	if !ok {
		t.Fatalf("%s is not dispatched", method)
	}
	payload, err := json.Marshal(registerWireRequest{TenantID: tenantID, Username: username, CSRPEM: servicetest.RegistrationCSR(t)})
	if err != nil {
		t.Fatal(err)
	}
	out, err := handler(context.Background(), payload)
	ans := quicRegisterAnswer{out: out, err: err}
	if err != nil {
		st, body := mapServiceError(err)
		ans.status, ans.body = st, string(body)
	}
	return ans
}

func newRegistrationQUICServer(reg service.RegistrationServicer) *Server {
	if reg == nil {
		return NewServer(nil, nil, "localhost:0")
	}
	return NewServer(nil, nil, "localhost:0", WithRegistration(reg))
}

func TestHandleRegister_WithoutARegistrationServiceIsClosed(t *testing.T) {
	closed := registerOverQUIC(t, newRegistrationQUICServer(nil), servicetest.RegistrationOpenTenant, "alice")
	if !errors.Is(closed.err, service.ErrRegistrationClosed) {
		t.Fatalf("no service: err = %v, want ErrRegistrationClosed", closed.err)
	}

	// The answer is the one an invite_only tenant gets from a node that has
	// the service: a caller cannot tell the two apart.
	inviteOnly := registerOverQUIC(t, newRegistrationQUICServer(servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly).Service),
		servicetest.RegistrationInviteOnlyTenant, "alice")
	if inviteOnly.err == nil || closed.status != inviteOnly.status || closed.body != inviteOnly.body {
		t.Fatalf("no service = %d %q, invite_only = %d %q (%v); want the same answer",
			closed.status, closed.body, inviteOnly.status, inviteOnly.body, inviteOnly.err)
	}
}

func TestHandleRegister_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	srv := newRegistrationQUICServer(servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen).Service)
	inviteOnly := registerOverQUIC(t, srv, servicetest.RegistrationInviteOnlyTenant, "alice")
	unknown := registerOverQUIC(t, srv, servicetest.RegistrationUnknownTenant, "alice")
	if !errors.Is(inviteOnly.err, service.ErrRegistrationClosed) {
		t.Fatalf("invite_only: err = %v, want ErrRegistrationClosed", inviteOnly.err)
	}
	if inviteOnly.status != unknown.status || inviteOnly.body != unknown.body {
		t.Fatalf("invite_only = %d %q, unknown = %d %q; want the same answer",
			inviteOnly.status, inviteOnly.body, unknown.status, unknown.body)
	}
}

// TestHandleRegister_TheSystemTenantIsRefusedAsAnUnknownOne: the system
// tenant is always invite-only (ruling 1873 item 461), even with a record
// that says open and a node default of open.
func TestHandleRegister_TheSystemTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen)
	srv := newRegistrationQUICServer(reg.Service)
	system := registerOverQUIC(t, srv, servicetest.RegistrationSystemTenant, "alice")
	unknown := registerOverQUIC(t, srv, servicetest.RegistrationUnknownTenant, "alice")
	if !errors.Is(system.err, service.ErrRegistrationClosed) {
		t.Fatalf("system: err = %v, want ErrRegistrationClosed", system.err)
	}
	if system.status != unknown.status || system.body != unknown.body {
		t.Fatalf("system = %d %q, unknown = %d %q; want the same answer",
			system.status, system.body, unknown.status, unknown.body)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationSystemTenant)
	if u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationSystemTenant, "alice"); err == nil {
		t.Fatalf("system tenant has account %+v after a refused Register", u)
	}
}

func TestHandleRegister_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	ans := registerOverQUIC(t, newRegistrationQUICServer(reg.Service), servicetest.RegistrationOpenTenant, "alice")
	if ans.err != nil {
		t.Fatalf("Register: %v", ans.err)
	}
	var resp registerWireResponse
	if err := json.Unmarshal(ans.out, &resp); err != nil {
		t.Fatalf("response %q: %v", ans.out, err)
	}
	if resp.Username != "alice" || resp.TenantID != servicetest.RegistrationOpenTenant || resp.Pending ||
		resp.Certificate == nil || resp.Certificate.CertPEM == "" {
		t.Fatalf("response = %+v, want an active account with a certificate", resp)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != resp.UserID || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}
}
