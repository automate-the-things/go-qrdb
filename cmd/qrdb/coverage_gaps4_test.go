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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ===========================================================================
// AdminBinding — service error paths
// ===========================================================================

// TestAdminBinding_Health_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Health_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Health()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_Status_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Status_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Status()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_Peers_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Peers_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Peers()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_Capabilities_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Capabilities_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Capabilities()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_AddMember_ServiceError exercises the service error path
// in AdminBinding.AddMember.
func TestAdminBinding_AddMember_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.AddMember(1, 2, "127.0.0.1:8080")
	if err == nil {
		t.Fatal("expected error when admin service AddMember fails")
	}
}

// TestAdminBinding_RemoveMember_ServiceError exercises the service error path
// in AdminBinding.RemoveMember.
func TestAdminBinding_RemoveMember_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.RemoveMember(1, 2)
	if err == nil {
		t.Fatal("expected error when admin service RemoveMember fails")
	}
}

// TestAdminBinding_RequestSnapshot_ServiceError exercises the service error
// path in AdminBinding.RequestSnapshot.
func TestAdminBinding_RequestSnapshot_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.RequestSnapshot(1)
	if err == nil {
		t.Fatal("expected error when admin service RequestSnapshot fails")
	}
}

// TestAdminBinding_Drain_ServiceError exercises the service error path
// in AdminBinding.Drain.
func TestAdminBinding_Drain_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.Drain()
	if err == nil {
		t.Fatal("expected error when admin service Drain fails")
	}
}

// ===========================================================================
// barrier.go — service error paths for the canonical surface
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
// barrier.go — YAML output of newBarrierStatusCmd
// ===========================================================================

// TestBarrierStatusCmd_YAMLOutput verifies that --output yaml prints the
// status as YAML.
func TestBarrierStatusCmd_YAMLOutput(t *testing.T) {
	root := newBarrierTestRoot(t, &mockBarrierService{})
	out, err := executeCommand(root, "--output", "yaml", "barrier", "status")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "strategy: passphrase\n") {
		t.Fatalf("output = %q, want the status as YAML", out)
	}
}

// ===========================================================================
// cleanupPIDFile — error paths remove nothing
// ===========================================================================

// requirePIDFileKept fails the test if cleaning up without a usable config
// directory removes a PID file from the working directory.
func requirePIDFileKept(t *testing.T, d *DaemonBinding) {
	t.Helper()
	t.Chdir(t.TempDir())
	if err := os.WriteFile("qrdbd.pid", []byte("1"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	d.cleanupPIDFile()
	if _, err := os.Stat("qrdbd.pid"); err != nil {
		t.Fatalf("PID file in the working directory: %v, want it kept", err)
	}
}

// TestCleanupPIDFile_ConfigDirError verifies that nothing is removed when the
// config directory cannot be resolved (HOME and XDG_CONFIG_HOME unset).
func TestCleanupPIDFile_ConfigDirError(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("XDG_CONFIG_HOME", "")

	log := testLogger(t)
	d := NewDaemonBinding(log, "")
	// configDir is empty — resolveConfigDir will call os.UserConfigDir() which
	// fails when both HOME and XDG_CONFIG_HOME are unset on Linux.
	requirePIDFileKept(t, d)
}

// TestCleanupPIDFile_MkdirAllError verifies that nothing is removed when
// the configured directory cannot be created.
func TestCleanupPIDFile_MkdirAllError(t *testing.T) {
	blockFile := filepath.Join(t.TempDir(), "block")
	if err := os.WriteFile(blockFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	log := testLogger(t)
	d := NewDaemonBinding(log, "")
	d.configDir = blockFile + "/sub" // sub-path of a regular file fails MkdirAll

	requirePIDFileKept(t, d)
}

// ===========================================================================
// barrier.go — service error paths for ops verbs (not part of canonical
// surface but retained for ops parity)
// ===========================================================================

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
