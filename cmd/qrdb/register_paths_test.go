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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// pendingRegistrationGate is a composer's gate that holds every request
// for approval: the account is created pending, with no credential bound.
type pendingRegistrationGate struct{}

func (pendingRegistrationGate) AdmitRegistration(context.Context, service.RegistrationRequest) (service.RegistrationDecision, error) {
	return service.RegistrationDecision{Pending: true}, nil
}

func startPendingRegisterCLIServer(t *testing.T) (*servicetest.RealRegistration, []string) {
	t.Helper()
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	reg.Service.WithRegistrationGate(pendingRegistrationGate{})
	return reg, startRegisterCLIServer(t, reg.Service)
}

func writeRegisterCSR(t *testing.T) string {
	t.Helper()
	csrFile := filepath.Join(t.TempDir(), "req.csr")
	if err := os.WriteFile(csrFile, []byte(servicetest.RegistrationCSR(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	return csrFile
}

func TestRegisterCmd_PendingTextWritesOnlyTheKey(t *testing.T) {
	reg, global := startPendingRegisterCLIServer(t)
	outDir := t.TempDir()

	args := append(global, "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "carol", "--out", outDir)
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	for _, want := range []string{
		"Account: carol (tenant " + servicetest.RegistrationOpenTenant + ")",
		"Status: pending",
		"Private key written to " + filepath.Join(outDir, "key.pem"),
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q lacks %q", out, want)
		}
	}
	if data, err := os.ReadFile(filepath.Join(outDir, "key.pem")); err != nil || len(data) == 0 {
		t.Fatalf("key.pem: %v (%d bytes), want the generated key written", err, len(data))
	}
	if _, err := os.Stat(filepath.Join(outDir, "cert.pem")); !os.IsNotExist(err) {
		t.Fatalf("cert.pem stat = %v, want no certificate for a pending account", err)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "carol")
	if err != nil || u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want a pending account that cannot authenticate", u, err)
	}
}

func TestRegisterCmd_PendingTextWithCSRWritesNothing(t *testing.T) {
	_, global := startPendingRegisterCLIServer(t)

	args := append(global, "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "dave", "--csr", writeRegisterCSR(t))
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	if !strings.Contains(out, "Status: pending") || strings.Contains(out, "Private key written") {
		t.Fatalf("output %q, want a pending account and no key written", out)
	}
}

func TestRegisterCmd_PendingYAMLWritesTheKeyToOut(t *testing.T) {
	_, global := startPendingRegisterCLIServer(t)
	outDir := t.TempDir()

	args := append(global, "--output", "yaml", "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "erin", "--out", outDir)
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	if !strings.Contains(out, "erin") || !strings.Contains(out, "true") || strings.Contains(out, "BEGIN CERTIFICATE") {
		t.Fatalf("output %q, want a pending account without a certificate", out)
	}
	if data, err := os.ReadFile(filepath.Join(outDir, "key.pem")); err != nil || len(data) == 0 {
		t.Fatalf("key.pem: %v (%d bytes), want the generated key written", err, len(data))
	}
}

func TestRegisterCmd_ActiveYAMLWithCSR(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	global := startRegisterCLIServer(t, reg.Service)

	args := append(global, "--output", "yaml", "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "frank", "--csr", writeRegisterCSR(t))
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	if !strings.Contains(out, "BEGIN CERTIFICATE") || !strings.Contains(out, "frank") {
		t.Fatalf("output %q, want the active account with its certificate", out)
	}
}

func TestRegisterCmd_ActiveTextWithOutNamesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	global := startRegisterCLIServer(t, reg.Service)
	outDir := t.TempDir()

	args := append(global, "register",
		"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "gina", "--out", outDir)
	out, err := executeCommand(newRootCmd(), args...)
	if err != nil {
		t.Fatalf("qrdb register: %v\noutput: %s", err, out)
	}
	for _, want := range []string{"Status: active", "Account: gina (tenant " + servicetest.RegistrationOpenTenant + ")"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q lacks %q", out, want)
		}
	}
	if data, err := os.ReadFile(filepath.Join(outDir, "cert.pem")); err != nil || len(data) == 0 {
		t.Fatalf("cert.pem: %v (%d bytes), want it written to --out", err, len(data))
	}
}

// An --out that is a regular file cannot hold key.pem or cert.pem: every
// output mode reports the write failure.
func TestRegisterCmd_UnwritableOutFails(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("json active", func(t *testing.T) {
		reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
		global := startRegisterCLIServer(t, reg.Service)
		args := append(global, "--output", "json", "register",
			"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "hank", "--out", notADir)
		var dce *DirectoryCreateError
		if _, err := executeCommand(newRootCmd(), args...); !errors.As(err, &dce) {
			t.Fatalf("qrdb register: err = %v, want *DirectoryCreateError", err)
		}
	})
	t.Run("text pending", func(t *testing.T) {
		_, global := startPendingRegisterCLIServer(t)
		args := append(global, "register",
			"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "ivy", "--out", notADir)
		var dce *DirectoryCreateError
		if _, err := executeCommand(newRootCmd(), args...); !errors.As(err, &dce) {
			t.Fatalf("qrdb register: err = %v, want *DirectoryCreateError", err)
		}
	})
}

// A --csr, --cert or --chain that cannot be read fails before any request
// is sent.
func TestRegisterCmd_UnreadableInputFilesFail(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	global := startRegisterCLIServer(t, reg.Service)
	csrFile := writeRegisterCSR(t)
	missing := filepath.Join(t.TempDir(), "missing.pem")

	cases := map[string][]string{
		"csr":   {"--csr", missing},
		"cert":  {"--csr", csrFile, "--cert", missing},
		"chain": {"--csr", csrFile, "--cert", csrFile, "--chain", missing},
	}
	for name, extra := range cases {
		t.Run(name, func(t *testing.T) {
			args := append(append([]string{}, global...), "register",
				"--tenant-id", servicetest.RegistrationOpenTenant, "--username", "jack")
			args = append(args, extra...)
			var fre *FileReadError
			_, err := executeCommand(newRootCmd(), args...)
			if !errors.As(err, &fre) || fre.Path != missing {
				t.Fatalf("qrdb register: err = %v, want *FileReadError for %s", err, missing)
			}
		})
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	if _, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "jack"); err == nil {
		t.Fatal("an account exists after every input file failed to read")
	}
}

func TestTenantRegistrationGetCmd_UnknownTenantFails(t *testing.T) {
	tenants := authtest.NewTenants(t, "acme")
	if _, err := executeTenantCmd(t, tenants, "registration", "get", "nosuchtenant"); err == nil {
		t.Fatal("tenant registration get of an unknown tenant succeeded, want an error")
	}
}

func TestPrintTenantRegistration_JSONAndYAML(t *testing.T) {
	oldWriter, oldFormat := outputWriter, outputFormat
	t.Cleanup(func() { outputWriter, outputFormat = oldWriter, oldFormat })
	want := transport.TenantRegistration{TenantID: "acme", Mode: "inherit", Effective: "invite_only"}

	var buf bytes.Buffer
	outputWriter, outputFormat = &buf, "json"
	r := want
	if err := printTenantRegistration(&r); err != nil {
		t.Fatalf("json: printTenantRegistration: %v", err)
	}
	var got transport.TenantRegistration
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil || got != want {
		t.Fatalf("json: decoded %+v, %v from %q; want %+v", got, err, buf.String(), want)
	}

	buf.Reset()
	outputFormat = "yaml"
	if err := printTenantRegistration(&r); err != nil {
		t.Fatalf("yaml: printTenantRegistration: %v", err)
	}
	for _, v := range []string{"acme", "inherit", "invite_only"} {
		if !strings.Contains(buf.String(), v) {
			t.Fatalf("yaml output %q lacks %q", buf.String(), v)
		}
	}
}

func TestTenantBinding_SetThenGetRegistration(t *testing.T) {
	b := newTestTenantBinding(t, authtest.NewTenants(t, "acme"))

	set, err := b.SetRegistration(&transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: string(tenant.RegistrationModeOpen)})
	if err != nil {
		t.Fatalf("SetRegistration: %v", err)
	}
	if set.TenantID != "acme" || set.Mode != string(tenant.RegistrationModeOpen) {
		t.Fatalf("SetRegistration = %+v, want acme open", set)
	}
	got, err := b.GetRegistration("acme")
	if err != nil || got.Mode != set.Mode || got.Effective != set.Effective {
		t.Fatalf("GetRegistration = %+v, %v; want %+v", got, err, set)
	}

	if _, err := b.SetRegistration(&transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "sometimes"}); err == nil {
		t.Fatal("SetRegistration(mode sometimes) succeeded, want a refusal")
	}
	if _, err := b.GetRegistration("nosuchtenant"); err == nil {
		t.Fatal("GetRegistration(unknown tenant) succeeded, want an error")
	}
}

func TestTenantBinding_Registration_NotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))

	var notConn *NotConnectedError
	if _, err := b.SetRegistration(&transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"}); !errors.As(err, &notConn) {
		t.Fatalf("SetRegistration: err = %v, want *NotConnectedError", err)
	}
	if _, err := b.GetRegistration("acme"); !errors.As(err, &notConn) {
		t.Fatalf("GetRegistration: err = %v, want *NotConnectedError", err)
	}
}
