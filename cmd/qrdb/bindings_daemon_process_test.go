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

// Tests of the DaemonBinding: configuration directory, PID file, logs and the
// tracked process.
package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

// ---------------------------------------------------------------------------
// bindings_daemon.go - resolveConfigDir, cleanupPIDFile
// ---------------------------------------------------------------------------

func TestDaemonBinding_ResolveConfigDir_UsesTempDir(t *testing.T) {
	d := newTestDaemonBinding(t)

	configDir, err := d.resolveConfigDir()
	if err != nil {
		t.Fatalf("resolveConfigDir: %v", err)
	}
	if configDir != d.configDir {
		t.Fatalf("expected %q, got %q", d.configDir, configDir)
	}
}

func TestDaemonBinding_ResolveConfigDir_CreatesDir(t *testing.T) {
	d := newTestDaemonBinding(t)
	// Change configDir to a subdir that doesn't exist yet
	d.configDir = d.configDir + "/subdir"

	configDir, err := d.resolveConfigDir()
	if err != nil {
		t.Fatalf("resolveConfigDir: %v", err)
	}
	if configDir != d.configDir {
		t.Fatalf("expected %q, got %q", d.configDir, configDir)
	}

	// Directory should have been created
	if _, statErr := os.Stat(d.configDir); os.IsNotExist(statErr) {
		t.Fatal("expected directory to be created")
	}
}

func TestDaemonBinding_CleanupPIDFile_NoFile(t *testing.T) {
	d := newTestDaemonBinding(t)
	// Should be a no-op if the file doesn't exist
	d.cleanupPIDFile()
}

func TestDaemonBinding_CleanupPIDFile_DeletesExistingFile(t *testing.T) {
	d := newTestDaemonBinding(t)

	// Write a PID file
	pidPath := d.configDir + "/qrdbd.pid"
	if err := os.WriteFile(pidPath, []byte("1234"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	d.cleanupPIDFile()

	if _, err := os.Stat(pidPath); !os.IsNotExist(err) {
		t.Fatal("expected PID file to be removed after cleanupPIDFile")
	}
}

// ===========================================================================
// bindings_daemon.go — Start when already running
// ===========================================================================

func TestDaemonBinding_Start_AlreadyRunning(t *testing.T) {
	d := newTestDaemonBinding(t)
	// Inject current process to simulate "already running" state.
	proc, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatalf("FindProcess: %v", err)
	}
	d.process.Store(proc)

	// Start should return DaemonAlreadyRunningError.
	err = d.Start("/tmp/config.yaml")
	var dare *DaemonAlreadyRunningError
	if !errors.As(err, &dare) {
		t.Fatalf("expected DaemonAlreadyRunningError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// DaemonBinding.shutdown without a tracked process. With one it has no test
// here: injecting os.Getpid() would send SIGTERM to the test binary.
// ---------------------------------------------------------------------------

func TestDaemonBinding_Shutdown_NoProcess(t *testing.T) {
	d := newTestDaemonBinding(t)
	// shutdown with no tracked process is a no-op.
	d.shutdown(context.Background())
}

// ---------------------------------------------------------------------------
// DaemonBinding.GetLogs - with explicit logFile
// ---------------------------------------------------------------------------

func TestDaemonBinding_GetLogs_WithExplicitLogFile(t *testing.T) {
	tmpFile, err := os.CreateTemp(t.TempDir(), "test-*.log")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	_, _ = tmpFile.WriteString("log line 1\nlog line 2\n")
	_ = tmpFile.Close()

	log := testLogger(t)
	d := NewDaemonBinding(log, tmpFile.Name())
	d.configDir = t.TempDir()

	logs, err := d.GetLogs(10)
	if err != nil {
		t.Fatalf("GetLogs: %v", err)
	}
	if !strings.Contains(logs, "log line 1") {
		t.Fatalf("expected 'log line 1' in logs, got: %q", logs)
	}
}

func TestDaemonBinding_GetLogs_ExplicitLogFileNotExist(t *testing.T) {
	log := testLogger(t)
	d := NewDaemonBinding(log, "/nonexistent/path/to/logfile.log")
	d.configDir = t.TempDir()

	logs, err := d.GetLogs(10)
	if err != nil {
		t.Fatalf("expected no error for non-existent explicit log file, got: %v", err)
	}
	if logs != "" {
		t.Fatalf("expected empty string for non-existent log file, got: %q", logs)
	}
}

// ---------------------------------------------------------------------------
// bindings_daemon.go - Status with in-memory process
// ---------------------------------------------------------------------------

func TestDaemonBinding_Status_WithInMemoryProcess(t *testing.T) {
	d := newTestDaemonBinding(t)

	// Inject the current process into the daemon binding to simulate
	// a tracked process.
	proc, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatalf("FindProcess: %v", err)
	}
	d.process.Store(proc)

	status, err := d.Status()
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if !status.Running {
		t.Error("expected Running to be true when process is tracked")
	}
	if status.PID != os.Getpid() {
		t.Errorf("expected PID %d, got %d", os.Getpid(), status.PID)
	}
}
