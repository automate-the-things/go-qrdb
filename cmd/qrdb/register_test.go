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

package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// registerTestAdmin answers only Health; the register command never needs
// more of the admin service.
type registerTestAdmin struct{ service.AdminServicer }

func (registerTestAdmin) Health(context.Context) (*service.HealthStatus, error) {
	return &service.HealthStatus{Status: "ok"}, nil
}

// startRegisterCLIServer serves REST over TLS with a real registration
// service and returns the global flags that point qrdb at it.
func startRegisterCLIServer(t *testing.T, reg service.RegistrationServicer) []string {
	t.Helper()
	cert, caFile := plaintextTargetCert(t)
	srv := restserver.NewServer(nil, registerTestAdmin{}, "127.0.0.1:0",
		restserver.WithRegistration(reg),
		restserver.WithTLS(tlstest.Listener(t, nil, tlsconfig.ServerOptions{Certificates: []tls.Certificate{cert}})),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return []string{"--transport", "rest", "--server", "https://" + srv.Addr(), "--ca-file", caFile}
}

func TestRegisterCmd_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	global := startRegisterCLIServer(t, reg.Service)
	outDir := t.TempDir()

	args := append(global, "--output", "json", "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "alice",
		"--email", "alice@example.com", "--name", "Alice", "--out", outDir)
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	var res transport.RegisterResult
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("decode %q: %v", out, err)
	}
	if res.Username != "alice" || res.TenantID != servicetest.RegistrationOpenTenant || res.Pending ||
		res.Certificate == nil || res.Certificate.CertPEM == "" {
		t.Fatalf("register = %+v, want an active account with a certificate", res)
	}
	for _, f := range []string{"cert.pem", "key.pem"} {
		if data, err := os.ReadFile(filepath.Join(outDir, f)); err != nil || len(data) == 0 {
			t.Fatalf("%s: %v (%d bytes), want it written to --out", f, err, len(data))
		}
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != res.UserID || u.Email != "alice@example.com" || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}
}

func TestRegisterCmd_TextOutputWithCSR(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	global := startRegisterCLIServer(t, reg.Service)
	csrFile := filepath.Join(t.TempDir(), "req.csr")
	if err := os.WriteFile(csrFile, []byte(servicetest.RegistrationCSR(t)), 0o600); err != nil {
		t.Fatal(err)
	}

	args := append(global, "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "bob", "--csr", csrFile)
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	for _, want := range []string{"Status: active", "Account: bob (tenant " + servicetest.RegistrationOpenTenant + ")", "BEGIN CERTIFICATE"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q lacks %q", out, want)
		}
	}
}

func TestRegisterCmd_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen)
	global := startRegisterCLIServer(t, reg.Service)
	register := func(tenantID string) error {
		args := append(append([]string{}, global...), "register",
			"--tenant-id", tenantID, "--username", "alice", "--out", t.TempDir())
		_, err := executeCommand(newRootCmd(), args...)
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

func TestRegisterCmd_WithoutCSRNeedsOut(t *testing.T) {
	_, err := executeCommand(newRootCmd(), "register", "--tenant-id", "t", "--username", "alice")
	if err == nil || !strings.Contains(err.Error(), "--out") {
		t.Fatalf("err = %v, want the missing --out refusal", err)
	}
}

func TestIsRegisterCmd_OnlyTheTopLevelCommand(t *testing.T) {
	root := newRootCmd()
	top, _, err := root.Find([]string{"register"})
	if err != nil || !isRegisterCmd(top) {
		t.Fatalf("qrdb register: isRegisterCmd = false (%v)", err)
	}
	nested, _, err := root.Find([]string{"barrier", "officer", "register"})
	if err != nil || nested.Name() != "register" || isRegisterCmd(nested) {
		t.Fatalf("barrier officer register: found %v (%v), want a nested command isRegisterCmd refuses", nested, err)
	}
}
