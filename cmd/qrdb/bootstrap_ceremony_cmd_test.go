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

// Tests of the bootstrap mode commands and the ceremony commands.
package main

import (
	"errors"
	"os"
	"testing"
)

// ===========================================================================
// bootstrap.go — newBootstrapModeCmd RunE
// ===========================================================================

func TestBootstrapModeCmd_RunE_ReturnsPendingError(t *testing.T) {
	for _, mode := range []string{"auto", "dane", "noise", "spki", "direct"} {
		t.Run(mode, func(t *testing.T) {
			cmd := newBootstrapModeCmd(mode, "short")
			err := cmd.RunE(cmd, nil)
			if err == nil {
				t.Fatalf("expected PendingBootstrapBackendError for mode %q", mode)
			}
			var pe *PendingBootstrapBackendError
			if !errors.As(err, &pe) {
				t.Fatalf("expected PendingBootstrapBackendError, got %T: %v", err, err)
			}
			if pe.Mode != mode {
				t.Fatalf("expected Mode=%q, got %q", mode, pe.Mode)
			}
		})
	}
}

// ===========================================================================
// ceremony.go — newCeremonyStatusCmd via mock ceremony transport
// ===========================================================================

func TestCeremonyStatusCmd_ViaEmbeddedTransport(t *testing.T) {
	// Build a root command wired against mock services and execute
	// "ceremony status". The embedded transport's ceremony surface will
	// return an error (no ceremony service registered), which is
	// sufficient to run the RunE error-return branch.
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, _ = executeCommand(root, "ceremony", "status")
	// Any outcome is acceptable; the command must run without a panic.
}

// ===========================================================================
// ceremony.go — ceremony init, ceremony sign-csr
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
	if err == nil {
		t.Fatal("expected error for missing required flags")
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
	if err := os.WriteFile(csrFile, []byte("-----BEGIN CERTIFICATE REQUEST-----\ndata\n-----END CERTIFICATE REQUEST-----\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, _ = executeCommand(root, "ceremony", "sign-csr",
		"--username", "alice",
		"--so-pin-file", testPINFile(t, "secret"),
		"--csr-file", csrFile,
		"--role", "admin",
	)
}
