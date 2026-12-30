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

package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// ===========================================================================
// barrier init
// ===========================================================================

// TestBarrierInitCmd_ServiceError exercises the service error path of
// the canonical `barrier init` verb.
func TestBarrierInitCmd_ServiceError(t *testing.T) {
	svc := &mockBarrierService{
		initializeFn: func(_ context.Context, _ []byte) error {
			return errors.New("init: barrier already initialized")
		},
	}
	root := newBarrierTestRoot(t, svc)
	_, err := executeCommand(root, "barrier", "init",
		"--barrier-strategy", "passphrase", "--passphrase", "pass")
	if err == nil {
		t.Fatal("expected service error from barrier init")
	}
	if !strings.Contains(err.Error(), "already initialized") {
		t.Fatalf("expected service error message, got: %q", err.Error())
	}
}

// ===========================================================================
// barrier seal
// ===========================================================================

// TestBarrierSealCmd_ServiceError verifies that a service error from
// BarrierSeal is propagated.
func TestBarrierSealCmd_ServiceError(t *testing.T) {
	svc := &mockBarrierService{
		sealFn: func(_ context.Context) error {
			return errors.New("barrier: seal failed")
		},
	}
	root := newBarrierTestRoot(t, svc)
	// -y skips the destructive-action confirmation prompt so the call
	// reaches the service and surfaces its error.
	_, err := executeCommand(root, "barrier", "seal", "-y")
	if err == nil {
		t.Fatal("expected error from barrier seal when service fails")
	}
	if !strings.Contains(err.Error(), "seal failed") {
		t.Fatalf("expected 'seal failed' in error, got: %q", err.Error())
	}
}

// TestBarrierSealCmd_NoExtraArgs verifies that cobra.NoArgs rejects
// positional arguments.
func TestBarrierSealCmd_NoExtraArgs(t *testing.T) {
	root := newBarrierTestRoot(t, &mockBarrierService{})
	_, err := executeCommand(root, "barrier", "seal", "unexpected-arg")
	if err == nil {
		t.Fatal("expected error for unexpected positional argument")
	}
}

// ===========================================================================
// barrier status
// ===========================================================================

// TestBarrierStatusCmd_YAMLOutput exercises the YAML branch of
// newBarrierStatusCmd.
func TestBarrierStatusCmd_YAMLOutput(t *testing.T) {
	root := newBarrierTestRoot(t, &mockBarrierService{})
	_, err := executeCommand(root, "--output", "yaml", "barrier", "status")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// ===========================================================================
// barrier recovery
// ===========================================================================

// TestBarrierRecoveryStatusCmd_JSONOutput exercises the JSON output branch.
func TestBarrierRecoveryStatusCmd_JSONOutput(t *testing.T) {
	svc := &mockBarrierService{
		hasRecoveryKeysFn: func(_ context.Context) (bool, error) {
			return true, nil
		},
	}
	root := newBarrierTestRoot(t, svc)
	out, err := executeCommand(root, "--output", "json", "barrier", "recovery", "status")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// JSON output must be non-empty.
	if strings.TrimSpace(out) == "" {
		t.Errorf("expected non-empty JSON output")
	}
}

// TestBarrierRecoveryStatusCmd_YAMLOutput exercises the YAML output branch.
func TestBarrierRecoveryStatusCmd_YAMLOutput(t *testing.T) {
	svc := &mockBarrierService{
		hasRecoveryKeysFn: func(_ context.Context) (bool, error) {
			return false, nil
		},
	}
	root := newBarrierTestRoot(t, svc)
	_, err := executeCommand(root, "--output", "yaml", "barrier", "recovery", "status")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestBarrierRecoveryDeleteCmd_ServiceError exercises the error return
// in newBarrierRecoveryDeleteCmd.
func TestBarrierRecoveryDeleteCmd_ServiceError(t *testing.T) {
	svc := &mockBarrierService{
		deleteRecoveryFn: func(_ context.Context) error {
			return errors.New("delete-recovery: operation not allowed")
		},
	}
	root := newBarrierTestRoot(t, svc)
	_, err := executeCommand(root, "barrier", "recovery", "delete")
	if err == nil {
		t.Fatal("expected error from recovery delete when service fails")
	}
}
