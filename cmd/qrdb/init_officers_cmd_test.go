//go:build !integration

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// init_officers_cmd_test.go verifies `qrdb init --officers`
// (parseOfficerFlags and its wiring into runInit / CeremonyInitializeRequest).
package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// capturingCeremonyService implements service.CeremonyServicer, overriding
// only CeremonyInitialize to capture the *service.CeremonyInitializeOptions
// the CLI actually sends -- notably Officers, which mockCeremonyService
// (ceremony_cli_helpers_test.go) discards. Every other method is inherited
// from the embedded nil interface.
type capturingCeremonyService struct {
	service.CeremonyServicer
	gotOpts *service.CeremonyInitializeOptions
	err     error
}

func (m *capturingCeremonyService) CeremonyInitialize(_ context.Context, _ ceremony.CeremonyCA, opts *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	m.gotOpts = opts
	if m.err != nil {
		return nil, m.err
	}
	// The real service issues one certificate per enrolled holder, in
	// request order.
	var holders []service.CeremonyHolderCert
	if opts != nil {
		for _, o := range opts.Officers {
			holders = append(holders, service.CeremonyHolderCert{Username: o.Username, Role: o.Role, CertPEM: []byte("---CERT " + o.Username + "---")})
		}
	}
	return &service.CeremonyInitResult{
		SPKIPin:    "abc123",
		CACertPEM:  []byte("---CA---"),
		TLSCertPEM: []byte("---TLS---"),
		State:      "initialized",
		ShareCount: 3,
		Holders:    holders,
	}, nil
}

// newTestRootCmdInitOfficers mirrors newTestRootCmdInit (init_coverage_test.go)
// but wires a capturingCeremonyService so --officers can be asserted on.
func newTestRootCmdInitOfficers(svc *capturingCeremonyService) *cobra.Command {
	rootCmd := newRootCmd()

	rootCmd.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
		format, _ := cmd.Root().PersistentFlags().GetString("output")
		if err := validateOutputFormat(format); err != nil {
			return err
		}
		outputFormat = format

		tr, err := embedded.New(
			newMockKVService(),
			newMockAdminService(),
			embedded.WithCeremonyService(svc),
			embedded.WithCeremonyCA(&mockCeremonyCA{}),
		)
		if err != nil {
			return err
		}
		c, err := sdk.NewClient(tr)
		if err != nil {
			return err
		}
		if err := c.Connect(cmd.Context()); err != nil {
			return err
		}
		client = c
		return nil
	}

	return rootCmd
}

// ---------------------------------------------------------------------------
// parseOfficerFlags -- direct unit tests
// ---------------------------------------------------------------------------

func TestParseOfficerFlags_Empty(t *testing.T) {
	got, err := parseOfficerFlags("--officers", transport.RoleSecurityOfficer, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != nil {
		t.Errorf("expected nil officers for empty input, got %v", got)
	}
}

func TestParseOfficerFlags_ValidEntries(t *testing.T) {
	csrPath := writeOfficerTempFile(t, "alice.csr", []byte("ALICE-CSR-PEM"))
	got, err := parseOfficerFlags("--officers", transport.RoleSecurityOfficer, []string{"alice=" + csrPath})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 || got[0].Username != "alice" || got[0].CSRPEM != "ALICE-CSR-PEM" || got[0].Role != transport.RoleSecurityOfficer {
		t.Fatalf("unexpected officers: %+v", got)
	}
}

func TestParseOfficerFlags_MultipleEntries(t *testing.T) {
	alicePath := writeOfficerTempFile(t, "alice.csr", []byte("ALICE-CSR"))
	bobPath := writeOfficerTempFile(t, "bob.csr", []byte("BOB-CSR"))
	got, err := parseOfficerFlags("--officers", transport.RoleSecurityOfficer, []string{"alice=" + alicePath, "bob=" + bobPath})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 || got[0].Username != "alice" || got[1].Username != "bob" {
		t.Fatalf("unexpected officers: %+v", got)
	}
}

func TestParseOfficerFlags_MalformedEntry(t *testing.T) {
	_, err := parseOfficerFlags("--officers", transport.RoleSecurityOfficer, []string{"no-equals-sign"})
	if err == nil {
		t.Fatal("expected an error for a malformed --officers entry")
	}
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) {
		t.Errorf("expected *InvalidArgError, got: %v (%T)", err, err)
	}
}

func TestParseOfficerFlags_EmptyUsername(t *testing.T) {
	csrPath := writeOfficerTempFile(t, "x.csr", []byte("X"))
	_, err := parseOfficerFlags("--officers", transport.RoleSecurityOfficer, []string{"=" + csrPath})
	if err == nil {
		t.Fatal("expected an error for an empty username")
	}
}

func TestParseOfficerFlags_MissingCSRFile(t *testing.T) {
	_, err := parseOfficerFlags("--officers", transport.RoleSecurityOfficer, []string{"alice=" + filepath.Join(t.TempDir(), "missing.csr")})
	if err == nil {
		t.Fatal("expected an error for a missing CSR file")
	}
	var fileErr *FileReadError
	if !errors.As(err, &fileErr) {
		t.Errorf("expected *FileReadError, got: %v (%T)", err, err)
	}
}

// ---------------------------------------------------------------------------
// qrdb init --officers -- end-to-end (in-process) success case
// ---------------------------------------------------------------------------

// TestInitCmd_ShamirWithOfficers_Success proves the admin enrols Security
// Officers and key custodians the same way: --officers and --custodians CSRs
// are read from disk and forwarded, each with its role, together with the
// factor policy, through CeremonyInitializeRequest -> CeremonyInitializeOptions.
func TestInitCmd_ShamirWithOfficers_Success(t *testing.T) {
	alicePath := writeOfficerTempFile(t, "alice.csr", []byte("ALICE-CSR-PEM"))
	bobPath := writeOfficerTempFile(t, "bob.csr", []byte("BOB-CSR-PEM"))

	svc := &capturingCeremonyService{}
	root := newTestRootCmdInitOfficers(svc)

	out, err := executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "shamir", "--shares", "2", "--threshold", "2",
		"--admin-generate",
		"--officers", "alice="+alicePath,
		"--custodians", "bob="+bobPath,
		"--policy", "any-enrolled",
	)
	if err != nil {
		t.Fatalf("init --officers --custodians: %v\noutput: %s", err, out)
	}

	if svc.gotOpts == nil {
		t.Fatal("CeremonyInitialize was not called")
	}
	if len(svc.gotOpts.Officers) != 2 {
		t.Fatalf("expected 2 officers forwarded, got %d: %+v", len(svc.gotOpts.Officers), svc.gotOpts.Officers)
	}
	if o := svc.gotOpts.Officers[0]; o.Username != "alice" || o.CSRPEM != "ALICE-CSR-PEM" || o.Role != seal.RoleSecurityOfficer {
		t.Errorf("holder[0] mismatch: %+v", o)
	}
	if o := svc.gotOpts.Officers[1]; o.Username != "bob" || o.CSRPEM != "BOB-CSR-PEM" || o.Role != seal.RoleCustodian {
		t.Errorf("holder[1] mismatch: %+v", o)
	}
	if svc.gotOpts.Policy != seal.FactorPolicyAnyEnrolled {
		t.Errorf("policy = %q, want any-enrolled", svc.gotOpts.Policy)
	}
	if svc.gotOpts.Threshold != 2 {
		t.Errorf("expected threshold 2 forwarded, got %d", svc.gotOpts.Threshold)
	}
	for _, want := range []string{"Holder:      alice (so)", "---CERT alice---", "Holder:      bob (custodian)", "---CERT bob---"} {
		if !strings.Contains(out, want) {
			t.Errorf("init output missing %q:\n%s", want, out)
		}
	}
}

// --so-cert is verified against --admin-cert-pool, so the pool is accepted
// and sent whenever the SO's certificate needs it, whichever way the admin
// is credentialed: a CSR or a generated admin with an externally issued SO.
func TestInitCmd_SOCertPoolWithoutAdminCert(t *testing.T) {
	csrPath := writeOfficerTempFile(t, "admin.csr", []byte("ADMIN-CSR-PEM"))
	soPath := writeOfficerTempFile(t, "so.pem", []byte("SO-CERT-PEM"))
	poolPath := writeOfficerTempFile(t, "roots.pem", []byte("SO-POOL-PEM"))
	for name, admin := range map[string][]string{
		"csr admin":       {"--admin-csr", csrPath},
		"generated admin": {"--admin-generate"},
	} {
		t.Run(name, func(t *testing.T) {
			svc := &capturingCeremonyService{}
			root := newTestRootCmdInitOfficers(svc)
			args := append([]string{"init", "--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"), "--passphrase", "test-passphrase"}, admin...)
			args = append(args, "--so-username", "officer", "--so-cert", soPath, "--admin-cert-pool", poolPath)
			out, err := executeCommand(root, args...)
			if err != nil {
				t.Fatalf("init %v: %v\noutput: %s", admin, err, out)
			}
			if svc.gotOpts == nil {
				t.Fatal("CeremonyInitialize was not called")
			}
			if svc.gotOpts.AdminCertPoolPEM != "SO-POOL-PEM" {
				t.Errorf("AdminCertPoolPEM = %q, want the --admin-cert-pool contents", svc.gotOpts.AdminCertPoolPEM)
			}
			if svc.gotOpts.SOUsername != "officer" || svc.gotOpts.SOCertPEM != "SO-CERT-PEM" {
				t.Errorf("SO not forwarded: %q %q", svc.gotOpts.SOUsername, svc.gotOpts.SOCertPEM)
			}
		})
	}
}

// A pool neither presented certificate is verified against is still
// refused: without --admin-cert or --so-cert nothing would use it.
func TestInitCmd_AdminCertPoolWithoutPresentedCertRefused(t *testing.T) {
	csrPath := writeOfficerTempFile(t, "admin.csr", []byte("ADMIN-CSR-PEM"))
	soCSRPath := writeOfficerTempFile(t, "so.csr", []byte("SO-CSR-PEM"))
	poolPath := writeOfficerTempFile(t, "roots.pem", []byte("SO-POOL-PEM"))
	svc := &capturingCeremonyService{}
	root := newTestRootCmdInitOfficers(svc)
	_, err := executeCommand(root, "init", "--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"), "--passphrase", "test-passphrase",
		"--admin-csr", csrPath, "--so-username", "officer", "--so-csr", soCSRPath, "--admin-cert-pool", poolPath)
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) || invalid.Arg != "--admin-cert-pool" {
		t.Fatalf("err = %v, want an --admin-cert-pool InvalidArgError", err)
	}
	if svc.gotOpts != nil {
		t.Error("CeremonyInitialize was called for a refused flag set")
	}
}

// TestInitCmd_CustodiansFlagMalformed_LocalError proves a malformed
// --custodians entry fails before any call, like a malformed --officers one.
func TestInitCmd_CustodiansFlagMalformed_LocalError(t *testing.T) {
	svc := &capturingCeremonyService{}
	root := newTestRootCmdInitOfficers(svc)
	// go-qrdb#548: --barrier-strategy defaults to "passphrase", which now
	// requires --passphrase (qrdb init brings the system barrier up
	// itself); "none" needs no passphrase, so this reaches --custodians
	// parsing rather than failing earlier on the now-missing --passphrase.
	_, err := executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "none",
		"--admin-generate",
		"--custodians", "not-a-valid-entry",
	)
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) || invalid.Arg != "--custodians" {
		t.Fatalf("err = %v, want an InvalidArgError on --custodians", err)
	}
	if svc.gotOpts != nil {
		t.Error("CeremonyInitialize should not have been called for a local validation failure")
	}
}

// TestInitCmd_SharesMustMatchHolders proves --shares is N: the key is split
// to exactly the named holders, so a --shares that disagrees with the number
// of --officers plus --custodians is refused before any call, rather than the
// split silently following the holder count.
func TestInitCmd_SharesMustMatchHolders(t *testing.T) {
	alicePath := writeOfficerTempFile(t, "alice.csr", []byte("ALICE-CSR-PEM"))
	bobPath := writeOfficerTempFile(t, "bob.csr", []byte("BOB-CSR-PEM"))
	for name, shares := range map[string]string{"more shares than holders": "3", "fewer shares than holders": "2"} {
		t.Run(name, func(t *testing.T) {
			svc := &capturingCeremonyService{}
			root := newTestRootCmdInitOfficers(svc)
			args := []string{"init", "--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"),
				"--barrier-strategy", "shamir", "--shares", shares, "--threshold", "2",
				"--admin-generate",
				"--officers", "alice=" + alicePath, "--custodians", "bob=" + bobPath}
			if shares == "2" {
				args = append(args, "--custodians", "carol="+bobPath)
			}
			_, err := executeCommand(root, args...)
			var invalid *InvalidArgError
			if !errors.As(err, &invalid) || invalid.Arg != "--shares" {
				t.Fatalf("err = %v, want an InvalidArgError on --shares", err)
			}
			if svc.gotOpts != nil {
				t.Fatal("CeremonyInitialize was called with a holder count that disagrees with --shares")
			}
		})
	}
}

// TestInitCmd_OfficersFlagMalformed_LocalError proves a malformed
// --officers entry fails before any network call, via the same typed
// InvalidArgError parseOfficerFlags returns directly.
func TestInitCmd_OfficersFlagMalformed_LocalError(t *testing.T) {
	svc := &capturingCeremonyService{}
	root := newTestRootCmdInitOfficers(svc)

	// go-qrdb#548: "none" needs no --passphrase, so this reaches
	// --officers parsing rather than failing earlier on the now-required
	// --passphrase for the default "passphrase" strategy.
	_, err := executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "none",
		"--admin-generate",
		"--officers", "not-a-valid-entry",
	)
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) || invalid.Arg != "--officers" {
		t.Fatalf("err = %v, want an InvalidArgError on --officers", err)
	}
	if svc.gotOpts != nil {
		t.Error("CeremonyInitialize should not have been called for a local validation failure")
	}
}

// TestInitCmd_NoOfficers_ServiceRejects proves that omitting --officers
// still reaches the ceremony (Officers is nil, not silently populated),
// letting the server's own M-of-N validation apply -- this is the
// existing fail-closed contract TestCLI_Init_ShamirFlags_RequiresOfficers
// pins at the integration layer.
func TestInitCmd_NoOfficers_ServiceRejects(t *testing.T) {
	svc := &capturingCeremonyService{err: errors.New("ceremony: M-of-N requires at least one officer")}
	root := newTestRootCmdInitOfficers(svc)

	_, err := executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"), "--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "shamir", "--shares", "3", "--threshold", "2",
		"--admin-generate",
	)
	if err == nil {
		t.Fatal("expected the service's ErrNoOfficers-equivalent error to propagate")
	}
	if svc.gotOpts == nil {
		t.Fatal("CeremonyInitialize should have been called")
	}
	if len(svc.gotOpts.Officers) != 0 {
		t.Errorf("expected no officers forwarded, got %+v", svc.gotOpts.Officers)
	}
}

// writeOfficerTempFile writes content to name under a fresh temp dir and
// returns its path.
func writeOfficerTempFile(t *testing.T, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("writing temp file: %v", err)
	}
	return path
}
