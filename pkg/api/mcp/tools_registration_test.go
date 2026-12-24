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
	"crypto/tls"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// startRegistrationMCP is a real MCP server over TLS whose middleware admits
// only a bearer token no test presents, with reg as its registration service
// (none when reg is nil). It returns an initialized anonymous session.
func startRegistrationMCP(t *testing.T, reg service.RegistrationServicer) *mcpSession {
	t.Helper()
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(&bearerStubAuthenticator{token: "Bearer good"}))
	tlsCfg := testTLSConfig(t)
	opts := []ServerOption{WithTLS(tlsCfg), WithAuthMiddleware(mw)}
	if reg != nil {
		opts = append(opts, WithRegistration(reg))
	}
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", opts...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: tlsCfg.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS13,
	}}}
	t.Cleanup(client.CloseIdleConnections)
	s := &mcpSession{t: t, url: "https://" + srv.Addr() + "/mcp", client: client}
	s.initialize()
	return s
}

// mcpRegisterAnswer is one qrdb_register call's JSON-RPC result.
type mcpRegisterAnswer struct {
	body    string
	isError bool
	text    string
}

// registerOverMCP calls qrdb_register anonymously for username in tenantID
// with a fresh CSR.
func registerOverMCP(t *testing.T, s *mcpSession, tenantID, username string) mcpRegisterAnswer {
	t.Helper()
	call, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": toolNameRegister, "arguments": map[string]any{
			"tenant_id": tenantID, "username": username, "csr_pem": servicetest.RegistrationCSR(t),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	status, body := s.post(string(call))
	if status != http.StatusOK {
		t.Fatalf("qrdb_register: status %d, body %q", status, body)
	}
	var rpc struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(body), &rpc); err != nil {
		t.Fatalf("qrdb_register: body %q: %v", body, err)
	}
	ans := mcpRegisterAnswer{body: body, isError: rpc.Result.IsError}
	if len(rpc.Result.Content) > 0 {
		ans.text = rpc.Result.Content[0].Text
	}
	return ans
}

func TestRegisterTool_WithoutARegistrationServiceIsClosed(t *testing.T) {
	closed := registerOverMCP(t, startRegistrationMCP(t, nil), servicetest.RegistrationOpenTenant, "alice")
	if !closed.isError || !strings.Contains(closed.text, service.ErrRegistrationClosed.Error()) {
		t.Fatalf("no service = %q, want the registration-closed refusal", closed.body)
	}

	// The answer is the one an invite_only tenant gets from a node that has
	// the service: a caller cannot tell the two apart.
	inviteOnly := registerOverMCP(t, startRegistrationMCP(t, servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly).Service),
		servicetest.RegistrationInviteOnlyTenant, "alice")
	if closed.body != inviteOnly.body {
		t.Fatalf("no service = %q, invite_only = %q; want the same answer", closed.body, inviteOnly.body)
	}
}

func TestRegisterTool_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	s := startRegistrationMCP(t, servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen).Service)
	inviteOnly := registerOverMCP(t, s, servicetest.RegistrationInviteOnlyTenant, "alice")
	unknown := registerOverMCP(t, s, servicetest.RegistrationUnknownTenant, "alice")
	if !inviteOnly.isError || !strings.Contains(inviteOnly.text, service.ErrRegistrationClosed.Error()) {
		t.Fatalf("invite_only = %q, want the registration-closed refusal", inviteOnly.body)
	}
	if inviteOnly.body != unknown.body {
		t.Fatalf("invite_only = %q, unknown = %q; want the same answer", inviteOnly.body, unknown.body)
	}
}

func TestRegisterTool_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	ans := registerOverMCP(t, startRegistrationMCP(t, reg.Service), servicetest.RegistrationOpenTenant, "alice")
	if ans.isError {
		t.Fatalf("qrdb_register refused: %q", ans.body)
	}
	var res registerResult
	if err := json.Unmarshal([]byte(ans.text), &res); err != nil {
		t.Fatalf("result %q: %v", ans.text, err)
	}
	if res.Username != "alice" || res.TenantID != servicetest.RegistrationOpenTenant || res.Pending ||
		res.Certificate == nil || res.Certificate.CertPEM == "" {
		t.Fatalf("result = %+v, want an active account with a certificate", res)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != res.UserID || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}
}
