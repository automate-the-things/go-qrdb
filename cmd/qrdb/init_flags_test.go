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

// Tests of the init command: its flags, the system SO flags and its run against a
// mock ceremony transport.
package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// init.go — resolveAndValidateInitFlags
// ===========================================================================

func TestResolveAndValidateInitFlags_TwoStdinPINs(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           pinInput{flag: "so-pin", label: "SO PIN", stdin: true},
		userPin:         pinInput{flag: "user-pin", label: "User PIN", stdin: true},
		barrierStrategy: "passphrase",
	}
	err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP")
	var ia *InvalidArgError
	if !errors.As(err, &ia) || ia.Arg != "--user-pin-stdin" {
		t.Fatalf("expected InvalidArgError on --user-pin-stdin, got %T: %v", err, err)
	}
}

func TestInitPIN_NoSourceNoTerminal(t *testing.T) {
	cmd := newInitCmd()
	cmd.SetIn(strings.NewReader(""))
	f := &initFlags{
		soPin:   testPINInput(t, "so-pin", "s"),
		userPin: pinInput{flag: "user-pin", label: "User PIN"},
	}
	_, err := readPIN(cmd, &f.userPin, pinRequired)
	var me *PINSourceMissingError
	if !errors.As(err, &me) || me.Flag != "user-pin" {
		t.Fatalf("expected PINSourceMissingError for the user PIN, got %T: %v", err, err)
	}
}

func TestResolveAndValidateInitFlags_InvalidStrategy(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{soPin: testPINInput(t, "so-pin", "s"), userPin: testPINInput(t, "user-pin", "u"), barrierStrategy: "rainbow"}
	err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP")
	if err == nil {
		t.Fatal("expected error for invalid barrier strategy")
	}
	var ia *InvalidArgError
	if !errors.As(err, &ia) {
		t.Fatalf("expected InvalidArgError, got %T: %v", err, err)
	}
}

func TestResolveAndValidateInitFlags_ShamirInvalidShares(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           testPINInput(t, "so-pin", "s"),
		userPin:         testPINInput(t, "user-pin", "u"),
		barrierStrategy: "shamir",
		shares:          1, // must be >= 2
		threshold:       1,
	}
	err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP")
	if err == nil {
		t.Fatal("expected error when shares < 2 with shamir")
	}
}

func TestResolveAndValidateInitFlags_ShamirInvalidThreshold(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           testPINInput(t, "so-pin", "s"),
		userPin:         testPINInput(t, "user-pin", "u"),
		barrierStrategy: "shamir",
		shares:          3,
		threshold:       1, // must be >= 2
	}
	err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP")
	if err == nil {
		t.Fatal("expected error when threshold < 2 with shamir")
	}
}

func TestResolveAndValidateInitFlags_ShamirThresholdExceedsShares(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           testPINInput(t, "so-pin", "s"),
		userPin:         testPINInput(t, "user-pin", "u"),
		barrierStrategy: "shamir",
		shares:          3,
		threshold:       5, // threshold > shares
	}
	err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP")
	if err == nil {
		t.Fatal("expected error when threshold > shares")
	}
}

func TestResolveAndValidateInitFlags_SharesWithNonShamir(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           testPINInput(t, "so-pin", "s"),
		userPin:         testPINInput(t, "user-pin", "u"),
		barrierStrategy: "passphrase",
		shares:          3,
	}
	err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP")
	if err == nil {
		t.Fatal("expected error: --shares is only valid with shamir")
	}
}

func TestResolveAndValidateInitFlags_ValidPassphrase(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           testPINInput(t, "so-pin", "s"),
		userPin:         testPINInput(t, "user-pin", "u"),
		barrierStrategy: "passphrase",
		passphrase:      "correct horse battery staple",
		adminGenerate:   true,
	}
	if err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP"); err != nil {
		t.Fatalf("valid passphrase flags rejected: %v", err)
	}
}

// The system SO flags (go-qrdb#1128): none, or a username with exactly one
// credential, and a chain only beside a presented certificate.
func TestResolveAndValidateInitFlags_SystemSO(t *testing.T) {
	cases := map[string]struct {
		username, csr, cert, chain string
		wantArg                    string
	}{
		"none":               {},
		"csr":                {username: "secofficer", csr: "so.csr"},
		"cert and chain":     {username: "secofficer", cert: "so.pem", chain: "chain.pem"},
		"both credentials":   {username: "secofficer", csr: "so.csr", cert: "so.pem", wantArg: "--so-csr/--so-cert"},
		"chain without cert": {username: "secofficer", csr: "so.csr", chain: "chain.pem", wantArg: "--so-chain"},
		"no username":        {csr: "so.csr", wantArg: "--so-username (required with --so-csr/--so-cert)"},
		"no credential":      {username: "secofficer", wantArg: "--so-csr or --so-cert (required with --so-username)"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := &initFlags{soPin: testPINInput(t, "so-pin", "s"), userPin: testPINInput(t, "user-pin", "u"), barrierStrategy: "none", adminGenerate: true,
				soUsername: tc.username, soCSR: tc.csr, soCert: tc.cert, soChain: tc.chain}
			err := resolveAndValidateInitFlags(newInitCmd(), f, "QRDB_TEST_NOOP")
			if tc.wantArg == "" {
				if err != nil {
					t.Fatalf("valid SO flags rejected: %v", err)
				}
				return
			}
			var invalid *InvalidArgError
			var missing *MissingArgError
			switch {
			case errors.As(err, &invalid):
				if invalid.Arg != tc.wantArg {
					t.Errorf("Arg = %q, want %q", invalid.Arg, tc.wantArg)
				}
			case errors.As(err, &missing):
				if missing.Arg != tc.wantArg {
					t.Errorf("Arg = %q, want %q", missing.Arg, tc.wantArg)
				}
			default:
				t.Fatalf("err = %v, want a typed argument error", err)
			}
		})
	}
}

// readSOFlags reads every SO file and reports the one it cannot read.
func TestReadSOFlags(t *testing.T) {
	dir := t.TempDir()
	csr := filepath.Join(dir, "so.csr")
	if err := os.WriteFile(csr, []byte("csr-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	req := &transport.CeremonyInitializeRequest{}
	if err := readSOFlags(&initFlags{soUsername: "secofficer", soCSR: csr}, req); err != nil {
		t.Fatalf("readSOFlags: %v", err)
	}
	if req.SOUsername != "secofficer" || req.SOCSRPEM != "csr-pem" || req.SOCertPEM != "" || req.SOChainPEM != "" {
		t.Errorf("req = %+v", req)
	}
	missing := filepath.Join(dir, "absent.pem")
	err := readSOFlags(&initFlags{soUsername: "secofficer", soCert: missing}, &transport.CeremonyInitializeRequest{})
	var readErr *FileReadError
	if !errors.As(err, &readErr) || readErr.Path != missing {
		t.Fatalf("err = %v, want FileReadError for %s", err, missing)
	}
}

func TestResolveAndValidateInitFlags_ValidShamir(t *testing.T) {
	cmd := newInitCmd()
	f := &initFlags{
		soPin:           testPINInput(t, "so-pin", "s"),
		userPin:         testPINInput(t, "user-pin", "u"),
		barrierStrategy: "shamir",
		shares:          5,
		threshold:       3,
		adminGenerate:   true,
	}
	if err := resolveAndValidateInitFlags(cmd, f, "QRDB_TEST_NOOP"); err != nil {
		t.Fatalf("valid shamir flags rejected: %v", err)
	}
}

// ===========================================================================
// init.go — runInit via mock ceremony transport
// The embedded transport's ceremony surface returns errors for requests
// that don't pass validation; this is enough to run the body of runInit.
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
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, _ = executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"),
		"--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "shamir",
		"--shares", "3",
		"--threshold", "2",
	)
}
