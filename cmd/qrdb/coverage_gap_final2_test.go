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

//go:build !integration

// coverage_gap_final2_test.go checks the ceremony, database, auth, barrier and
// index commands and the client construction against mock services.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ===========================================================================
// init.go — runInit via mock ceremony transport
// The embedded transport's ceremony surface returns errors for requests
// that don't pass validation; this is enough to cover the runInit body.
// ===========================================================================

func TestRunInit_ViaRootCmd_MissingFlags(t *testing.T) {
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	// A bare `init` lacks a required flag; the command fails before RunE,
	// before any PIN is read.
	_, err := executeCommand(root, "init")
	var ma *MissingArgError
	if !errors.As(err, &ma) {
		t.Fatalf("expected MissingArgError, got %T: %v", err, err)
	}
}

func TestRunInit_ViaRootCmd_Shamir(t *testing.T) {
	svc := &capturingCeremonyService{}
	newRoot := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
			embedded.WithCeremonyService(svc), embedded.WithCeremonyCA(&mockCeremonyCA{}))
	}
	args := []string{
		"init",
		"--so-pin-file", testPINFile(t, "sopin"),
		"--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "shamir",
		"--shares", "3",
		"--threshold", "2",
	}

	// Without an admin credential the command refuses before it sends anything.
	_, err := executeCommand(newRoot(), args...)
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) || svc.gotOpts != nil {
		t.Fatalf("init without an admin credential: err = %v, options sent = %+v, want it refused", err, svc.gotOpts)
	}

	if _, err := executeCommand(newRoot(), append(args, "--admin-generate")...); err != nil {
		t.Fatalf("init with shamir: %v", err)
	}
	if svc.gotOpts == nil || svc.gotOpts.Threshold != 2 {
		t.Fatalf("ceremony options = %+v, want threshold 2", svc.gotOpts)
	}
}

// ===========================================================================
// ceremony.go — ceremony commands
// ===========================================================================

func TestCeremonyInitCmd_NoLongerRegistered(t *testing.T) {
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	// "ceremony init" was collapsed into the root "init" command; no
	// redirect stub remains, so Find resolves no further than "ceremony"
	// itself, leaving "init" unconsumed.
	cmd, remaining, err := root.Find([]string{"ceremony", "init"})
	if err != nil {
		t.Fatalf("Find(ceremony init): %v", err)
	}
	if cmd.Name() != "ceremony" {
		t.Fatalf("resolved command = %q, want \"ceremony\"", cmd.Name())
	}
	if len(remaining) != 1 || remaining[0] != "init" {
		t.Fatalf("remaining args = %v, want [\"init\"] unconsumed", remaining)
	}
}

func TestCeremonySignCSRCmd_MissingFlags(t *testing.T) {
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, err := executeCommand(root, "ceremony", "sign-csr")
	want := `required flag(s) "csr-file", "role", "username" not set`
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("sign-csr without flags: err = %v, want it to contain %q", err, want)
	}
}

func TestCeremonySignCSRCmd_CSRFileNotFound(t *testing.T) {
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, err := executeCommand(root, "ceremony", "sign-csr",
		"--username", "alice",
		"--so-pin-file", testPINFile(t, "secret"),
		"--csr-file", "/nonexistent/path.csr",
		"--role", "admin",
	)
	if err == nil {
		t.Fatal("expected error for nonexistent CSR file")
	}
	var fre *FileReadError
	if !errors.As(err, &fre) {
		t.Fatalf("expected FileReadError, got %T: %v", err, err)
	}
}

func TestCeremonySignCSRCmd_WithValidCSRFile(t *testing.T) {
	csrFile := t.TempDir() + "/test.csr"
	const csrPEM = "-----BEGIN CERTIFICATE REQUEST-----\ndata\n-----END CERTIFICATE REQUEST-----\n"
	if err := os.WriteFile(csrFile, []byte(csrPEM), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	var got [4]string
	svc := &mockCeremonyService{
		signCSRFn: func(_ context.Context, username, soPin, csr, role string) (*service.CeremonySignCSRResult, error) {
			got = [4]string{username, soPin, csr, role}
			return &service.CeremonySignCSRResult{CertPEM: []byte("---SIGNED---")}, nil
		},
	}
	root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
		embedded.WithCeremonyService(svc), embedded.WithCeremonyCA(&mockCeremonyCA{}))
	out, err := executeCommand(root, "ceremony", "sign-csr",
		"--username", "alice",
		"--so-pin-file", testPINFile(t, "secret"),
		"--csr-file", csrFile,
		"--role", "admin",
	)
	if err != nil {
		t.Fatalf("ceremony sign-csr: %v", err)
	}
	if want := [4]string{"alice", "secret", csrPEM, "admin"}; got != want {
		t.Errorf("signing request = %q, want %q", got, want)
	}
	if !strings.Contains(out, "---SIGNED---") {
		t.Errorf("output = %q, want the signed certificate", out)
	}
}

// ===========================================================================
// database.go — update-etcd, update-raft, update-barrier, update-connection
// Use fnDatabaseService with non-nil return functions to avoid nil-pointer
// panics in printDatabaseInfo.
// ===========================================================================

// dbInfoFixture returns a non-nil DatabaseInfo for mock database services.
func dbInfoFixture(name string) *database.DatabaseInfo {
	return &database.DatabaseInfo{Name: name, Backend: "pebble", Status: "open"}
}

// requireDatabaseUpdated fails the test unless the command succeeded and
// printed the updated database.
func requireDatabaseUpdated(t *testing.T, out string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("database update: %v", err)
	}
	if !strings.Contains(out, "Name:    mydb\n") || !strings.Contains(out, "Status:  open\n") {
		t.Fatalf("output = %q, want the updated database", out)
	}
}

func TestDatabaseUpdateEtcdCmd_Success(t *testing.T) {
	var got *database.EtcdConfig
	dbSvc := &fnDatabaseService{
		updateEtcdFn: func(name string, cfg *database.EtcdConfig) (*database.DatabaseInfo, error) {
			got = cfg
			return dbInfoFixture(name), nil
		},
	}
	out, err := executeDatabaseCmd(t, dbSvc, "update-etcd", "mydb",
		"--enabled",
		"--listen-addr", "0.0.0.0:2379",
	)
	if found, _, _ := newRootCmd().Find([]string{"database", "update-etcd"}); found.Name() != "update-etcd" {
		// A binary built without the etcd protocol has no such command.
		if err == nil || !strings.Contains(err.Error(), `unknown command "update-etcd"`) {
			t.Fatalf("update-etcd without etcd support: err = %v, want it refused", err)
		}
		return
	}
	requireDatabaseUpdated(t, out, err)
	if got == nil || !got.Enabled || got.ListenAddr != "0.0.0.0:2379" {
		t.Errorf("etcd config = %+v, want enabled on 0.0.0.0:2379", got)
	}
}

func TestDatabaseUpdateRaftCmd_Success(t *testing.T) {
	var got *database.DatabaseRaftConfig
	dbSvc := &bindingDatabaseService{
		updateRaftFn: func(name string, cfg *database.DatabaseRaftConfig) (*database.DatabaseInfo, error) {
			got = cfg
			return dbInfoFixture(name), nil
		},
	}
	out, err := executeDatabaseCmd(t, dbSvc, "update-raft", "mydb", "--cluster-mode", "single")
	requireDatabaseUpdated(t, out, err)
	if got == nil || got.ClusterMode != "single" {
		t.Errorf("config = %+v, want cluster mode single", got)
	}
}

func TestDatabaseUpdateBarrierCmd_Enabled(t *testing.T) {
	var got *database.DatabaseBarrierConfig
	dbSvc := &bindingDatabaseService{
		updateBarrierFn: func(name string, cfg *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error) {
			got = cfg
			return dbInfoFixture(name), nil
		},
	}
	out, err := executeDatabaseCmd(t, dbSvc, "update-barrier", "mydb", "--enabled")
	requireDatabaseUpdated(t, out, err)
	if got == nil || !got.Enabled {
		t.Errorf("config = %+v, want enabled", got)
	}
}

func TestDatabaseUpdateConnectionCmd_Success(t *testing.T) {
	var got *database.DatabaseConnectionConfig
	dbSvc := &bindingDatabaseService{
		updateConnFn: func(name string, cfg *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error) {
			got = cfg
			return dbInfoFixture(name), nil
		},
	}
	out, err := executeDatabaseCmd(t, dbSvc, "update-connection", "mydb", "--address", "localhost:5000")
	requireDatabaseUpdated(t, out, err)
	if got == nil || got.Address != "localhost:5000" {
		t.Errorf("config = %+v, want address localhost:5000", got)
	}
}

// ===========================================================================
// auth.go — buildAddRequest, runAuthFactorAdd, runAuthFactorRotate and the
// output formats of runAuthLogin
// ===========================================================================

func TestBuildAddRequest_EmptyType(t *testing.T) {
	f := &authFactorAddFlags{factorType: ""}
	_, err := buildAddRequest(0, f)
	if err == nil {
		t.Fatal("expected error for empty factorType")
	}
	var ifte *InvalidFactorTypeError
	if !errors.As(err, &ifte) {
		t.Fatalf("expected InvalidFactorTypeError, got %T: %v", err, err)
	}
}

func TestBuildAddRequest_MissingLabel(t *testing.T) {
	f := &authFactorAddFlags{factorType: "fido2", label: "", credentialHex: "deadbeef"}
	_, err := buildAddRequest(0, f)
	if err == nil {
		t.Fatal("expected error for missing label")
	}
	var mle *MissingLabelError
	if !errors.As(err, &mle) {
		t.Fatalf("expected MissingLabelError, got %T: %v", err, err)
	}
}

func TestBuildAddRequest_Success_FIDO2(t *testing.T) {
	f := &authFactorAddFlags{
		factorType:    "fido2",
		label:         "my-key",
		credentialHex: "deadbeef",
		createdBy:     "admin",
	}
	req, err := buildAddRequest(42, f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.UserID != 42 || req.Type != "fido2" || req.Label != "my-key" {
		t.Fatalf("request = {UserID:%d Type:%q Label:%q}, want {42 fido2 my-key}", req.UserID, req.Type, req.Label)
	}
}

func TestBuildAddRequest_Success_PIV(t *testing.T) {
	f := &authFactorAddFlags{
		factorType:    "piv",
		label:         "piv-card",
		credentialHex: "cafebabe",
		pivSlot:       "9a",
	}
	req, err := buildAddRequest(0, f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.Type != "piv" {
		t.Fatalf("expected Type=piv, got %q", req.Type)
	}
}

func TestRunAuthFactorAdd_MissingUser(t *testing.T) {
	f := &authFactorAddFlags{user: ""}
	err := runAuthFactorAdd(context.Background(), f)
	if err == nil {
		t.Fatal("expected error for missing user")
	}
	var mue *MissingUserError
	if !errors.As(err, &mue) {
		t.Fatalf("expected MissingUserError, got %T: %v", err, err)
	}
}

func TestRunAuthFactorAdd_NoClient(t *testing.T) {
	// Use a valid userID but no client — should fail at userAuthFactorClient.
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	f := &authFactorAddFlags{
		user:          "1",
		factorType:    "fido2",
		label:         "key",
		credentialHex: "deadbeef",
	}
	err := runAuthFactorAdd(context.Background(), f)
	if err == nil {
		t.Fatal("expected error when no client")
	}
}

func TestRunAuthFactorRotate_WithUserID(t *testing.T) {
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	f := &authFactorAddFlags{
		user:          "42",
		factorType:    "piv",
		label:         "new-piv",
		credentialHex: "aabbccdd",
	}
	// The request is valid, so the failure comes from the missing client.
	if err := runAuthFactorRotate(context.Background(), "old-piv-id", f); err == nil {
		t.Fatal("expected error when no client")
	}
}

func TestRunAuthFactorRotate_InvalidUserID(t *testing.T) {
	f := &authFactorAddFlags{
		user:          "not-a-number",
		factorType:    "fido2",
		label:         "key",
		credentialHex: "deadbeef",
	}
	err := runAuthFactorRotate(context.Background(), "old-id", f)
	if err == nil {
		t.Fatal("expected error for invalid user ID in rotate")
	}
	var iue *InvalidUserIDError
	if !errors.As(err, &iue) {
		t.Fatalf("expected InvalidUserIDError, got %T: %v", err, err)
	}
}

func TestRunAuthFactorRotate_BuildRequestError(t *testing.T) {
	// buildAddRequest will fail because factorType is invalid.
	f := &authFactorAddFlags{factorType: "otp"}
	err := runAuthFactorRotate(context.Background(), "old-id", f)
	var ifte *InvalidFactorTypeError
	if !errors.As(err, &ifte) {
		t.Fatalf("expected InvalidFactorTypeError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_ValidMTLS_NoCert(t *testing.T) {
	// mtls method with no cert path → MissingCertPathError (before client call).
	err := runAuthLogin(context.Background(), "mtls", "", "")
	if err == nil {
		t.Fatal("expected error")
	}
	var mcp *MissingCertPathError
	if !errors.As(err, &mcp) {
		t.Fatalf("expected MissingCertPathError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_FIDO2_MissingHex(t *testing.T) {
	err := runAuthLogin(context.Background(), "fido2", "", "")
	var mc *MissingCredentialError
	if !errors.As(err, &mc) {
		t.Fatalf("expected MissingCredentialError, got %T: %v", err, err)
	}
}

func TestRunAuthLogin_FIDO2_ValidHex_NoClient(t *testing.T) {
	oldClient := client
	client = nil
	defer func() { client = oldClient }()

	err := runAuthLogin(context.Background(), "fido2", "", "deadbeef")
	// Should fail at userAuthFactorClient() since client is nil.
	if err == nil {
		t.Fatal("expected error when no client")
	}
}

// ===========================================================================
// config.go — buildClient embedded path + TLS paths
// ===========================================================================

func TestBuildClient_EmbeddedTransport(t *testing.T) {
	_, err := buildClient(context.Background(), transportEmbedded, "", "", "", "", "", defaultConnectTimeout)
	if err == nil {
		t.Fatal("expected EmbeddedTransportUnavailableError")
	}
	var etue *EmbeddedTransportUnavailableError
	if !errors.As(err, &etue) {
		t.Fatalf("expected EmbeddedTransportUnavailableError, got %T: %v", err, err)
	}
}

func TestBuildClient_GRPCWithTLS(t *testing.T) {
	// The CA file is read when the client connects, so a missing one fails
	// the connect before anything is dialled.
	_, err := buildClient(context.Background(), transportGRPC, "localhost:9999",
		"/nonexistent/ca.pem", "", "", "", defaultConnectTimeout)
	var ce *ConnectError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ConnectError, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "/nonexistent/ca.pem") {
		t.Fatalf("error = %q, want it to name the CA file", err)
	}
}

// ===========================================================================
// auth.go — userAuthFactorClient with real mock transport
// (Exercise the non-nil UserAuthFactors path)
// ===========================================================================

func TestRunAuthFactorRotate_JSON(t *testing.T) {
	tr, err := newMockUserAuthFactorTransport()
	if err != nil {
		t.Fatalf("newMockUserAuthFactorTransport: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("cl.Connect: %v", err)
	}
	defer func() { _ = cl.Close() }()

	oldClient := client
	client = cl
	defer func() { client = oldClient }()

	// Add factor first.
	addFlags := &authFactorAddFlags{
		user:          "1",
		factorType:    "piv",
		label:         "json-rotate",
		credentialHex: "aabb",
	}
	if err := runAuthFactorAdd(context.Background(), addFlags); err != nil {
		t.Fatalf("runAuthFactorAdd: %v", err)
	}

	resp, err := tr.ListAuthFactors(context.Background(), &transport.AuthFactorListRequest{UserID: 1})
	if err != nil || len(resp.Factors) != 1 {
		t.Fatalf("ListAuthFactors = %+v, %v, want the added factor", resp, err)
	}

	old := outputWriter
	oldFmt := outputFormat
	defer func() { outputWriter = old; outputFormat = oldFmt }()
	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = "json"

	rotateFlags := &authFactorAddFlags{
		factorType:    "piv",
		label:         "rotated-piv",
		credentialHex: "ccdd",
	}
	if err := runAuthFactorRotate(context.Background(), resp.Factors[0].ID, rotateFlags); err != nil {
		t.Fatalf("runAuthFactorRotate: %v", err)
	}
	if out := buf.String(); !json.Valid(buf.Bytes()) || !strings.Contains(out, "rotated-piv") {
		t.Fatalf("output = %q, want the new factor as JSON", out)
	}
}

func TestRunAuthLogin_Table_JSON_YAML(t *testing.T) {
	tr, err := newMockUserAuthFactorTransport()
	if err != nil {
		t.Fatalf("newMockUserAuthFactorTransport: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("cl.Connect: %v", err)
	}
	defer func() { _ = cl.Close() }()

	oldClient := client
	client = cl
	defer func() { client = oldClient }()

	// Add factor.
	if err := runAuthFactorAdd(context.Background(), &authFactorAddFlags{
		user:          "1",
		factorType:    "fido2",
		label:         "multi-format",
		credentialHex: "cafebabe",
	}); err != nil {
		t.Fatalf("runAuthFactorAdd: %v", err)
	}

	old, oldFmt := outputWriter, outputFormat
	defer func() { outputWriter, outputFormat = old, oldFmt }()

	for format, want := range map[string]string{
		"table": "Username:  user-1\n",
		"json":  `"username": "user-1"`,
		"yaml":  "username: user-1\n",
	} {
		t.Run(format, func(t *testing.T) {
			var buf bytes.Buffer
			outputWriter = &buf
			outputFormat = format
			if err := runAuthLogin(context.Background(), "fido2", "", "cafebabe"); err != nil {
				t.Fatalf("runAuthLogin: %v", err)
			}
			if out := buf.String(); !strings.Contains(out, want) {
				t.Fatalf("output = %q, want it to contain %q", out, want)
			}
		})
	}
}

// ===========================================================================
// loadCertCredentialAndMetadata — valid cert path
// ===========================================================================

func TestLoadCertCredentialAndMetadata_ValidPEM(t *testing.T) {
	// Generate a real self-signed certificate in-process using Go's
	// crypto library so the cert is always valid regardless of platform.
	certPEM := generateSelfSignedCertPEM(t)

	tmpFile := t.TempDir() + "/test.pem"
	if err := os.WriteFile(tmpFile, certPEM, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cred, meta, err := loadCertCredentialAndMetadata(tmpFile)
	if err != nil {
		t.Fatalf("loadCertCredentialAndMetadata: %v", err)
	}

	if len(cred) != 32 {
		t.Fatalf("expected 32-byte SHA-256 hash, got %d bytes", len(cred))
	}
	if meta["cert_fingerprint"] == "" {
		t.Fatal("expected cert_fingerprint in metadata")
	}
	if meta["cert_cn"] == "" {
		t.Fatal("expected cert_cn in metadata")
	}
}

// ===========================================================================
// barrier.go — recovery status
// ===========================================================================

func TestBarrierRecoveryStatusCmd_ViaRootCmd(t *testing.T) {
	root := newBarrierTestRoot(t, &mockBarrierService{
		hasRecoveryKeysFn: func(context.Context) (bool, error) { return true, nil },
	})
	out, err := executeCommand(root, "barrier", "recovery", "status")
	if err != nil {
		t.Fatalf("barrier recovery status: %v", err)
	}
	if out != "HasKeys: true\n" {
		t.Fatalf("output = %q, want the recovery keys reported present", out)
	}
}

// ===========================================================================
// Index cmd — newIndexListCmd output format paths
// ===========================================================================

// Ensure unused imports compile cleanly.
var _ = embedded.New
