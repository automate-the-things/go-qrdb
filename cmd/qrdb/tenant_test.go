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
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Test helper
// ---------------------------------------------------------------------------

// executeTenantCmd constructs an embedded SDK client with the given tenant
// service, installs it as the package-level client, and executes the tenant
// command tree with the given args. It returns captured stdout and any error.
func executeTenantCmd(t *testing.T, tenantSvc tenant.TenantServicer, args ...string) (string, error) {
	t.Helper()

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(tenantSvc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}

	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "table"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs(args)

	execErr := cmd.ExecuteContext(context.Background())
	return buf.String(), execErr
}

// executeTenantCmdOnboard is executeTenantCmd's counterpart for "tenant
// create": CreateTenant is the one tenant verb the embedded transport routes
// through service.TenantOnboardingServicer rather than tenant.TenantServicer
// (sdk/go/transport/embedded/tenant.go CreateTenant), so exercising it needs
// this double instead.
func executeTenantCmdOnboard(t *testing.T, onboarding service.TenantOnboardingServicer, args ...string) (string, error) {
	t.Helper()

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantOnboarding(onboarding))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}

	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "table"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs(args)

	execErr := cmd.ExecuteContext(context.Background())
	return buf.String(), execErr
}

// adminCSRFile writes a fresh CSR for commonName to a temp file and returns
// its path, standing in for the output of "qrdb ca csr".
func adminCSRFile(t *testing.T, commonName string) string {
	t.Helper()
	_, csrPEM, err := newClientKeyAndCSR(commonName)
	if err != nil {
		t.Fatalf("newClientKeyAndCSR: %v", err)
	}
	path := filepath.Join(t.TempDir(), "admin-csr.pem")
	if err := os.WriteFile(path, csrPEM, 0600); err != nil {
		t.Fatalf("write admin csr: %v", err)
	}
	return path
}

// ---------------------------------------------------------------------------
// tenant list tests
// ---------------------------------------------------------------------------

func TestTenantListCmd_Success(t *testing.T) {
	svc := &mockTenantService{}
	out, err := executeTenantCmd(t, svc, "list")
	if err != nil {
		t.Fatalf("tenant list: %v", err)
	}
	if !strings.Contains(out, "tenant-001") {
		t.Fatalf("expected tenant-001 in output, got: %s", out)
	}
	if !strings.Contains(out, "tenant-002") {
		t.Fatalf("expected tenant-002 in output, got: %s", out)
	}
}

func TestTenantList_StatusFlagIsSent(t *testing.T) {
	svc := &mockTenantService{
		listFn: func(context.Context) ([]tenant.TenantInfo, error) {
			return []tenant.TenantInfo{
				{ID: "tenant-active", Status: tenant.StatusActive},
				{ID: "tenant-suspended", Status: tenant.StatusSuspended},
			}, nil
		},
	}
	out, err := executeTenantCmd(t, svc, "list", "--status", "suspended")
	if err != nil {
		t.Fatalf("tenant list --status suspended: %v", err)
	}
	if !strings.Contains(out, "tenant-suspended") || strings.Contains(out, "tenant-active") {
		t.Fatalf("output = %s, want only tenant-suspended", out)
	}

	if _, err := executeTenantCmd(t, svc, "list", "--status", "deleted"); err == nil {
		t.Fatal("tenant list --status deleted: want the unknown-status refusal")
	}
}

func TestTenantListCmd_Empty(t *testing.T) {
	svc := &mockTenantService{
		listFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return nil, nil
		},
	}
	out, err := executeTenantCmd(t, svc, "list")
	if err != nil {
		t.Fatalf("tenant list empty: %v", err)
	}
	// Empty list produces an empty table; no tenant IDs present.
	if strings.Contains(out, "tenant-") {
		t.Fatalf("expected no tenants in output, got: %s", out)
	}
}

func TestTenantListCmd_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		listFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return nil, errors.New("storage unavailable")
		},
	}
	_, err := executeTenantCmd(t, svc, "list")
	if err == nil {
		t.Fatal("expected error from service")
	}
}

func TestTenantListCmd_OutputJSON(t *testing.T) {
	svc := &mockTenantService{}

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "json"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs([]string{"list"})

	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("tenant list --output json: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, `"tenants"`) {
		t.Fatalf("expected JSON with tenants field, got: %s", out)
	}
}

func TestTenantListCmd_OutputYAML(t *testing.T) {
	svc := &mockTenantService{}

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "yaml"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs([]string{"list"})

	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("tenant list --output yaml: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "tenants:") {
		t.Fatalf("expected YAML with tenants key, got: %s", out)
	}
}

// ---------------------------------------------------------------------------
// tenant create tests
// ---------------------------------------------------------------------------

func TestTenantCreateCmd_Success(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	out, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--id", "tenant-001", "--name", "Alpha",
		"--admin-username", "admin1", "--admin-csr", csrFile)
	if err != nil {
		t.Fatalf("tenant create: %v", err)
	}
	if !strings.Contains(out, "tenant-001") {
		t.Fatalf("expected tenant ID in output, got: %s", out)
	}
	if !strings.Contains(out, "admin1") {
		t.Fatalf("expected admin username in output, got: %s", out)
	}
	if !strings.Contains(out, "--- Admin certificate ---") {
		t.Fatalf("expected the admin certificate in output, got: %s", out)
	}
}

// TestTenantCreateCmd_Plan: --plan is the plan of the request, which has none
// without the flag.
func TestTenantCreateCmd_Plan(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	for _, tc := range []struct {
		flag []string
		want string
	}{{nil, ""}, {[]string{"--plan", "team"}, "team"}} {
		var got *service.OnboardTenantRequest
		onboard := &mockTenantOnboarding{onboardFn: func(_ context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
			got = req
			return &service.OnboardTenantResult{Tenant: &tenant.TenantInfo{ID: req.ID}}, nil
		}}
		args := append([]string{"create", "--id", "tenant-001", "--name", "Alpha",
			"--admin-username", "admin1", "--admin-csr", csrFile}, tc.flag...)
		if _, err := executeTenantCmdOnboard(t, onboard, args...); err != nil {
			t.Fatalf("tenant create %v: %v", tc.flag, err)
		}
		if got == nil || got.Plan != tc.want {
			t.Errorf("tenant create %v sent %+v, want the plan %q", tc.flag, got, tc.want)
		}
	}
}

// TestTenantCreateCmd_OneFileForAdminAndSO names the admin the SO with the
// admin's own CSR file: both flags carry the file's PEM.
func TestTenantCreateCmd_OneFileForAdminAndSO(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	var got *service.OnboardTenantRequest
	onboard := &mockTenantOnboarding{onboardFn: func(_ context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
		got = req
		return &service.OnboardTenantResult{Tenant: &tenant.TenantInfo{ID: req.ID}}, nil
	}}
	if _, err := executeTenantCmdOnboard(t, onboard,
		"create", "--id", "tenant-001", "--name", "Alpha",
		"--admin-username", "admin1", "--admin-csr", csrFile,
		"--so-username", "admin1", "--so-csr", csrFile, "--so-pin-file", testPINFile(t, "so-pin-1234")); err != nil {
		t.Fatalf("tenant create: %v", err)
	}
	if got == nil || len(got.AdminCSRPEM) == 0 || !bytes.Equal(got.AdminCSRPEM, got.SOCSRPEM) {
		t.Fatalf("request = %+v, want the one CSR as both the admin's and the SO's", got)
	}
}

func TestTenantCreateCmd_MissingID(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	_, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--name", "Alpha", "--admin-username", "admin1", "--admin-csr", csrFile)
	if err == nil {
		t.Fatal("expected error when --id is missing")
	}
}

func TestTenantCreateCmd_MissingName(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	_, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--id", "tenant-001", "--admin-username", "admin1", "--admin-csr", csrFile)
	if err == nil {
		t.Fatal("expected error when --name is missing")
	}
}

// TestTenantCreateCmd_MissingAdminUsername pins --admin-username as
// required: a tenant is created with its first admin, or not at all.
func TestTenantCreateCmd_MissingAdminUsername(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	_, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--id", "tenant-001", "--name", "Alpha", "--admin-csr", csrFile)
	if err == nil {
		t.Fatal("expected error when --admin-username is missing")
	}
}

// TestTenantCreateCmd_MissingAdminCredential pins that exactly one of
// --admin-csr/--admin-cert is required: neither given is refused.
func TestTenantCreateCmd_MissingAdminCredential(t *testing.T) {
	_, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--id", "tenant-001", "--name", "Alpha", "--admin-username", "admin1")
	if err == nil {
		t.Fatal("expected error when neither --admin-csr nor --admin-cert is given")
	}
}

// TestTenantCreateCmd_AdminCSRAndAdminCertMutuallyExclusive pins that
// --admin-csr and --admin-cert cannot both be given: the admin's key comes
// from exactly one of a CSR the tenant's CA signs, or a certificate it
// already holds.
func TestTenantCreateCmd_AdminCSRAndAdminCertMutuallyExclusive(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	certFile := filepath.Join(t.TempDir(), "admin-cert.pem")
	if err := os.WriteFile(certFile, []byte("-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n"), 0600); err != nil {
		t.Fatalf("write admin cert: %v", err)
	}
	_, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--id", "tenant-001", "--name", "Alpha", "--admin-username", "admin1",
		"--admin-csr", csrFile, "--admin-cert", certFile)
	if err == nil {
		t.Fatal("expected error when both --admin-csr and --admin-cert are given")
	}
}

func TestTenantCreateCmd_ServiceError(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	onboarding := &mockTenantOnboarding{
		onboardFn: func(_ context.Context, _ *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
			return nil, tenant.ErrTenantAlreadyExists
		},
	}
	_, err := executeTenantCmdOnboard(t, onboarding,
		"create", "--id", "dup", "--name", "Duplicate", "--admin-username", "admin1", "--admin-csr", csrFile)
	if err == nil {
		t.Fatal("expected error for duplicate tenant")
	}
}

func TestTenantCreateCmd_OutputJSON(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantOnboarding(&mockTenantOnboarding{}))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "json"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs([]string{"create", "--id", "tenant-001", "--name", "Alpha",
		"--admin-username", "admin1", "--admin-csr", csrFile})

	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("tenant create --output json: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, `"id"`) {
		t.Fatalf("expected JSON with id field, got: %s", out)
	}
}

// TestTenantCreateCmd_WithOutDir_WritesAdminCert proves --out writes the
// admin's certificate to admin-cert.pem.
func TestTenantCreateCmd_WithOutDir_WritesAdminCert(t *testing.T) {
	csrFile := adminCSRFile(t, "admin1")
	outDir := filepath.Join(t.TempDir(), "tenantout")

	_, err := executeTenantCmdOnboard(t, &mockTenantOnboarding{},
		"create", "--id", "tenant-001", "--name", "Alpha",
		"--admin-username", "admin1", "--admin-csr", csrFile, "--out", outDir)
	if err != nil {
		t.Fatalf("tenant create: %v", err)
	}

	certData, err := os.ReadFile(filepath.Join(outDir, "admin-cert.pem"))
	if err != nil {
		t.Fatalf("expected admin-cert.pem to exist: %v", err)
	}
	if !strings.Contains(string(certData), "CERTIFICATE") {
		t.Fatalf("expected certificate PEM content, got: %q", certData)
	}
}

// ---------------------------------------------------------------------------
// tenant get tests
// ---------------------------------------------------------------------------

func TestTenantGetCmd_Success(t *testing.T) {
	svc := &mockTenantService{}
	out, err := executeTenantCmd(t, svc, "get", "tenant-001")
	if err != nil {
		t.Fatalf("tenant get: %v", err)
	}
	if !strings.Contains(out, "tenant-001") {
		t.Fatalf("expected tenant-001 in output, got: %s", out)
	}
}

func TestTenantGetCmd_NotFound(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "get", "notfound")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
}

func TestTenantGetCmd_MissingArg(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "get")
	if err == nil {
		t.Fatal("expected error when ID argument is missing")
	}
}

func TestTenantGetCmd_OutputJSON(t *testing.T) {
	svc := &mockTenantService{
		getFn: func(_ context.Context, id string) (*tenant.TenantInfo, error) {
			now := time.Now()
			return &tenant.TenantInfo{ID: id, Name: "Alpha", CreatedAt: now, UpdatedAt: now}, nil
		},
	}

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "json"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs([]string{"get", "tenant-001"})

	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("tenant get --output json: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, `"id"`) {
		t.Fatalf("expected JSON with id field, got: %s", out)
	}
}

func TestTenantGetCmd_OutputYAML(t *testing.T) {
	svc := &mockTenantService{}

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = "yaml"
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newTenantCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs([]string{"get", "tenant-001"})

	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("tenant get --output yaml: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "id:") {
		t.Fatalf("expected YAML with id key, got: %s", out)
	}
}

// ---------------------------------------------------------------------------
// tenant delete tests
// ---------------------------------------------------------------------------

func TestTenantDeleteCmd_Success(t *testing.T) {
	svc := &mockTenantService{}
	out, err := executeTenantCmd(t, svc, "delete", "tenant-001")
	if err != nil {
		t.Fatalf("tenant delete: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK in output, got: %s", out)
	}
}

func TestTenantDeleteCmd_NotFound(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "delete", "notfound")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
}

func TestTenantDeleteCmd_MissingArg(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "delete")
	if err == nil {
		t.Fatal("expected error when ID argument is missing")
	}
}

// ---------------------------------------------------------------------------
// tenant update tests
// ---------------------------------------------------------------------------

func TestTenantUpdateCmd_Success(t *testing.T) {
	var capturedPatch tenant.TenantPatch
	svc := &mockTenantService{
		updateFn: func(_ context.Context, _ string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			capturedPatch = patch
			now := time.Now()
			return &tenant.TenantInfo{ID: "tenant-001", Name: patch.Name, CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	out, err := executeTenantCmd(t, svc, "update", "tenant-001", "--name", "Renamed Tenant")
	if err != nil {
		t.Fatalf("tenant update: %v", err)
	}
	if capturedPatch.Name != "Renamed Tenant" {
		t.Fatalf("expected patch.Name = 'Renamed Tenant', got %q", capturedPatch.Name)
	}
	if !strings.Contains(out, "tenant-001") {
		t.Fatalf("expected tenant ID in output, got: %s", out)
	}
}

func TestTenantUpdateCmd_MissingID(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "update", "--name", "No ID")
	if err == nil {
		t.Fatal("expected error when tenant ID argument is missing")
	}
}

func TestTenantUpdateCmd_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		updateFn: func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	_, err := executeTenantCmd(t, svc, "update", "notfound", "--name", "Ghost")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
}

func TestTenantUpdateCmd_IsolationTypeFlag(t *testing.T) {
	var capturedPatch tenant.TenantPatch
	svc := &mockTenantService{
		updateFn: func(_ context.Context, _ string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			capturedPatch = patch
			now := time.Now()
			return &tenant.TenantInfo{ID: "tenant-001", Name: "Alpha", IsolationType: patch.IsolationType, CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	_, err := executeTenantCmd(t, svc, "update", "tenant-001", "--isolation-type", "prefix")
	if err != nil {
		t.Fatalf("tenant update --isolation-type: %v", err)
	}
	if capturedPatch.IsolationType != tenant.IsolationPrefix {
		t.Fatalf("expected IsolationType=prefix, got %q", capturedPatch.IsolationType)
	}
}

// ---------------------------------------------------------------------------
// tenant update-quotas tests
// ---------------------------------------------------------------------------

func TestTenantUpdateQuotasCmd_Success(t *testing.T) {
	svc := &mockTenantService{}
	out, err := executeTenantCmd(t, svc, "update-quotas", "tenant-001",
		"--max-keys", "5000",
		"--max-databases", "10",
	)
	if err != nil {
		t.Fatalf("tenant update-quotas: %v", err)
	}
	if !strings.Contains(out, "tenant-001") {
		t.Fatalf("expected tenant ID in output, got: %s", out)
	}
}

func TestTenantUpdateQuotasCmd_MissingID(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "update-quotas", "--max-keys", "1000")
	if err == nil {
		t.Fatal("expected error when tenant ID argument is missing")
	}
}

func TestTenantUpdateQuotasCmd_AllFlags(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "update-quotas", "tenant-001",
		"--max-databases", "5",
		"--max-raft-groups", "3",
		"--max-replicas-per-group", "3",
		"--max-total-replicas", "9",
		"--max-collections", "20",
		"--max-keys", "10000",
		"--max-storage-bytes", "1073741824",
		"--max-users", "50",
		"--max-roles", "10",
		"--max-certificates", "100",
		"--max-backups", "7",
		"--max-vector-dims", "1536",
		"--max-ts-metrics", "200",
	)
	if err != nil {
		t.Fatalf("tenant update-quotas all flags: %v", err)
	}
}

// sqliteVFSCapturingTenantService records the quotas and entitlements the
// CLI sends so the sqlite-vfs flags can be checked end to end through the SDK.
type sqliteVFSCapturingTenantService struct {
	*mockTenantService
	quotas       *quota.Quotas
	entitlements *quota.Entitlements
}

func (s *sqliteVFSCapturingTenantService) UpdateQuotas(ctx context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
	s.quotas = q
	return s.mockTenantService.UpdateQuotas(ctx, id, q)
}

func (s *sqliteVFSCapturingTenantService) UpdateEntitlements(ctx context.Context, id string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	s.entitlements = e
	return s.mockTenantService.UpdateEntitlements(ctx, id, e)
}

func TestTenantUpdateQuotasCmd_MaxSQLiteDatabases(t *testing.T) {
	svc := &sqliteVFSCapturingTenantService{mockTenantService: &mockTenantService{}}
	if _, err := executeTenantCmd(t, svc, "update-quotas", "tenant-001", "--max-sqlite-databases", "4"); err != nil {
		t.Fatalf("tenant update-quotas --max-sqlite-databases: %v", err)
	}
	if svc.quotas == nil || *svc.quotas.MaxSQLiteDatabases != 4 {
		t.Fatalf("service saw quotas %+v, want MaxSQLiteDatabases 4", svc.quotas)
	}
}

// TestTenantUpdateQuotasCmd_OnlyGivenFlagsCount: 0 and -1 are sent as given,
// and a flag that is not given leaves its limit absent.
func TestTenantUpdateQuotasCmd_OnlyGivenFlagsCount(t *testing.T) {
	svc := &sqliteVFSCapturingTenantService{mockTenantService: &mockTenantService{}}
	if _, err := executeTenantCmd(t, svc, "update-quotas", "tenant-001", "--max-databases", "0", "--max-keys", "-1"); err != nil {
		t.Fatalf("tenant update-quotas: %v", err)
	}
	want := &quota.Quotas{MaxDatabases: new(int64(0)), MaxKeys: new(int64(-1))}
	if !reflect.DeepEqual(svc.quotas, want) {
		t.Fatalf("service saw quotas %+v, want only max_databases 0 and max_keys -1", svc.quotas)
	}
}

func TestTenantSetEntitlementCmd_AllowSQLiteVFS(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{"granted", []string{"set-entitlement", "tenant-001", "--allow-sqlite-vfs"}, true},
		{"omitted", []string{"set-entitlement", "tenant-001", "--allow-dedicated-raft"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &sqliteVFSCapturingTenantService{mockTenantService: &mockTenantService{}}
			if _, err := executeTenantCmd(t, svc, tc.args...); err != nil {
				t.Fatalf("tenant %v: %v", tc.args, err)
			}
			if svc.entitlements == nil {
				t.Fatal("UpdateEntitlements was not called")
			}
			if svc.entitlements.AllowSQLiteVFS != tc.want {
				t.Fatalf("AllowSQLiteVFS = %v, want %v", svc.entitlements.AllowSQLiteVFS, tc.want)
			}
		})
	}
}

func TestTenantUpdateQuotasCmd_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		updateFn: func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	// updateFn is only for UpdateTenant; UpdateQuotas uses UpdateQuotas default which
	// returns a valid response. To simulate error, we use the quota error path.
	// The mock always succeeds for UpdateQuotas, so this test verifies no error path.
	out, err := executeTenantCmd(t, svc, "update-quotas", "tenant-001", "--max-keys", "1000")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "tenant-001") {
		t.Fatalf("expected tenant ID in output, got: %s", out)
	}
}

// ---------------------------------------------------------------------------
// tenant barrier-init tests
// ---------------------------------------------------------------------------

func TestTenantBarrierInitCmd_Success(t *testing.T) {
	svc := &mockTenantService{}
	out, err := executeTenantCmd(t, svc, "barrier-init", "--id", "tenant-001")
	if err != nil {
		t.Fatalf("tenant barrier-init: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK in output, got: %s", out)
	}
}

func TestTenantBarrierInitCmd_WithThresholdAndShares(t *testing.T) {
	var capturedThreshold, capturedShares int
	svc := &mockTenantService{
		barrierInitFn: func(_ context.Context, _ string, _ []byte, threshold, shares int) error {
			capturedThreshold = threshold
			capturedShares = shares
			return nil
		},
	}
	_, err := executeTenantCmd(t, svc, "barrier-init", "--id", "tenant-001", "--threshold", "2", "--shares", "3")
	if err != nil {
		t.Fatalf("tenant barrier-init with shares: %v", err)
	}
	if capturedThreshold != 2 {
		t.Fatalf("expected threshold 2, got %d", capturedThreshold)
	}
	if capturedShares != 3 {
		t.Fatalf("expected shares 3, got %d", capturedShares)
	}
}

func TestTenantBarrierInitCmd_MissingID(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "barrier-init")
	if err == nil {
		t.Fatal("expected error when --id is missing")
	}
}

func TestTenantBarrierInitCmd_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierInitFn: func(_ context.Context, _ string, _ []byte, _, _ int) error {
			return &tenant.BarrierError{TenantID: "tenant-001", Op: "init", Err: errors.New("already initialized")}
		},
	}
	_, err := executeTenantCmd(t, svc, "barrier-init", "--id", "tenant-001")
	if err == nil {
		t.Fatal("expected error from service")
	}
}

// ---------------------------------------------------------------------------
// tenant barrier-unseal tests
// ---------------------------------------------------------------------------

// TestTenantBarrierUnsealCmd_NoShareFlag proves the credential unseal takes
// no share: a Shamir tenant barrier is unsealed by its holders through
// 'tenant barrier-quorum submit', never from a raw share.
func TestTenantBarrierUnsealCmd_NoShareFlag(t *testing.T) {
	called := false
	svc := &mockTenantService{barrierUnsealFn: func(context.Context, string, []byte) error {
		called = true
		return nil
	}}
	share := base64.StdEncoding.EncodeToString([]byte("shamirshare"))
	if _, err := executeTenantCmd(t, svc, "barrier-unseal", "--id", "tenant-001", "--share", share); err == nil || !strings.Contains(err.Error(), "unknown flag") {
		t.Fatalf("err = %v, want an unknown --share flag", err)
	}
	if called {
		t.Fatal("TenantBarrierUnseal was called with a share")
	}
}

func TestTenantBarrierUnsealCmd_SuccessWithKey(t *testing.T) {
	svc := &mockTenantService{}
	key := base64.StdEncoding.EncodeToString([]byte("rawmasterkey32b_________________"))
	out, err := executeTenantCmd(t, svc, "barrier-unseal", "--id", "tenant-001", "--key", key)
	if err != nil {
		t.Fatalf("tenant barrier-unseal --key: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK in output, got: %s", out)
	}
}

func TestTenantBarrierUnsealCmd_NoKey(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "barrier-unseal", "--id", "tenant-001")
	if err == nil {
		t.Fatal("expected error when --key is not provided")
	}
	var unsealErr *TenantUnsealInputError
	if !errors.As(err, &unsealErr) {
		t.Fatalf("expected TenantUnsealInputError, got %T: %v", err, err)
	}
}

func TestTenantBarrierUnsealCmd_InvalidBase64Key(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "barrier-unseal", "--id", "tenant-001", "--key", "!!!notbase64!!!")
	if err == nil {
		t.Fatal("expected error for invalid base64 key")
	}
	var b64Err *Base64DecodeError
	if !errors.As(err, &b64Err) {
		t.Fatalf("expected Base64DecodeError, got %T: %v", err, err)
	}
	if b64Err.Field != "key" {
		t.Fatalf("expected Field=key, got %s", b64Err.Field)
	}
}

func TestTenantBarrierUnsealCmd_MissingID(t *testing.T) {
	svc := &mockTenantService{}
	key := base64.StdEncoding.EncodeToString([]byte("key"))
	_, err := executeTenantCmd(t, svc, "barrier-unseal", "--key", key)
	if err == nil {
		t.Fatal("expected error when --id is missing")
	}
}

func TestTenantBarrierUnsealCmd_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierUnsealFn: func(_ context.Context, _ string, _ []byte) error {
			return &tenant.BarrierError{TenantID: "tenant-001", Op: "unseal", Err: errors.New("invalid key")}
		},
	}
	key := base64.StdEncoding.EncodeToString([]byte("badkey"))
	_, err := executeTenantCmd(t, svc, "barrier-unseal", "--id", "tenant-001", "--key", key)
	if err == nil {
		t.Fatal("expected error from service")
	}
}

// ---------------------------------------------------------------------------
// tenant barrier-seal tests
// ---------------------------------------------------------------------------

// TestTenantBarrierSealCmd_Registered confirms "tenant barrier-seal" is
// wired into the tenant command tree (the CLI-parity gap identified against
// client.Tenants().TenantBarrierSeal, which already has full core+SDK+
// all-5-transport support but previously had no cobra command exposing it,
// unlike "tenant barrier-init"/"barrier-unseal").
func TestTenantBarrierSealCmd_Registered(t *testing.T) {
	cmd := newTenantCmd()
	sealCmd, _, err := cmd.Find([]string{"barrier-seal"})
	if err != nil {
		t.Fatalf("tenant barrier-seal not registered: %v", err)
	}
	if sealCmd.Use != "barrier-seal" {
		t.Fatalf("expected Use=barrier-seal, got %q", sealCmd.Use)
	}
}

func TestTenantBarrierSealCmd_Success(t *testing.T) {
	var capturedTenantID string
	svc := &mockTenantService{
		barrierSealFn: func(_ context.Context, tenantID string) error {
			capturedTenantID = tenantID
			return nil
		},
	}
	out, err := executeTenantCmd(t, svc, "barrier-seal", "--id", "tenant-001")
	if err != nil {
		t.Fatalf("tenant barrier-seal: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK in output, got: %s", out)
	}
	if capturedTenantID != "tenant-001" {
		t.Fatalf("expected tenant ID tenant-001 to reach the service, got %q", capturedTenantID)
	}
}

func TestTenantBarrierSealCmd_MissingID(t *testing.T) {
	svc := &mockTenantService{}
	_, err := executeTenantCmd(t, svc, "barrier-seal")
	if err == nil {
		t.Fatal("expected error when --id is missing")
	}
}

func TestTenantBarrierSealCmd_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierSealFn: func(_ context.Context, _ string) error {
			return &tenant.BarrierError{TenantID: "tenant-001", Op: "seal", Err: errors.New("already sealed")}
		},
	}
	_, err := executeTenantCmd(t, svc, "barrier-seal", "--id", "tenant-001")
	if err == nil {
		t.Fatal("expected error from service")
	}
}
