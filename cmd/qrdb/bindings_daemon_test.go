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
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// newTestDaemonBinding creates a DaemonBinding with its config directory
// pointed at a temporary directory so tests never touch the real filesystem.
func newTestDaemonBinding(t *testing.T) *DaemonBinding {
	t.Helper()
	log := testLogger(t)
	d := NewDaemonBinding(log, "")
	d.configDir = t.TempDir()
	d.startup(context.Background())
	return d
}

// TestDaemonBinding_ResolveConfigDir_UserConfigDirFallback checks that an
// empty configDir resolves to daemonConfigDir under os.UserConfigDir, creates
// it, and resolves to the same path on a second call.
func TestDaemonBinding_ResolveConfigDir_UserConfigDirFallback(t *testing.T) {
	configHome := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", configHome)
	d := NewDaemonBinding(testLogger(t), "")
	want := filepath.Join(configHome, daemonConfigDir)

	got, err := d.resolveConfigDir()
	if err != nil {
		t.Fatalf("resolveConfigDir: %v", err)
	}
	if got != want {
		t.Fatalf("resolveConfigDir = %q, want %q", got, want)
	}
	if info, statErr := os.Stat(got); statErr != nil || !info.IsDir() {
		t.Fatalf("expected %q to be a created directory: %v", got, statErr)
	}

	again, err := d.resolveConfigDir()
	if err != nil {
		t.Fatalf("second resolveConfigDir: %v", err)
	}
	if again != got {
		t.Fatalf("second resolveConfigDir = %q, want %q", again, got)
	}
}

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

// TestDaemonBinding_Status_NotRunning verifies that Status returns a
// not-running status when no process is tracked and no PID file exists.
func TestDaemonBinding_Status_NotRunning(t *testing.T) {
	d := newTestDaemonBinding(t)

	status, err := d.Status()
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if status.Running {
		t.Error("expected Running to be false")
	}
	if status.PID != 0 {
		t.Errorf("expected PID 0, got %d", status.PID)
	}
	if status.LogFile == "" {
		t.Error("expected LogFile to be set")
	}
}

// TestDaemonBinding_ResolveLogPath_WithOverride verifies that resolveLogPath
// returns the explicit log file path unchanged.
func TestDaemonBinding_ResolveLogPath_WithOverride(t *testing.T) {
	want := filepath.Join(t.TempDir(), "custom-test.log")
	d := NewDaemonBinding(testLogger(t), want)

	got, err := d.resolveLogPath()
	if err != nil {
		t.Fatalf("resolveLogPath: %v", err)
	}
	if got != want {
		t.Errorf("resolveLogPath = %q, want %q", got, want)
	}
}

// TestDaemonBinding_ResolveLogPath_DefaultPath verifies that, with no
// override, resolveLogPath returns qrdbd.log in the config directory.
func TestDaemonBinding_ResolveLogPath_DefaultPath(t *testing.T) {
	d := newTestDaemonBinding(t)

	got, err := d.resolveLogPath()
	if err != nil {
		t.Fatalf("resolveLogPath: %v", err)
	}
	if want := filepath.Join(d.configDir, "qrdbd.log"); got != want {
		t.Errorf("resolveLogPath = %q, want %q", got, want)
	}
}

// TestDaemonBinding_Status_WithPidFile verifies that Status detects a
// stale PID file (process no longer running) and reports not-running.
func TestDaemonBinding_Status_WithPidFile(t *testing.T) {
	d := newTestDaemonBinding(t)

	// Write a PID file referencing a PID that almost certainly does not
	// exist. PID 2^22 - 1 is safe on Linux (max PID is typically 2^22).
	stalePID := 4194303
	pidPath := filepath.Join(d.configDir, "qrdbd.pid")
	if err := os.WriteFile(pidPath, []byte(strconv.Itoa(stalePID)), 0o600); err != nil {
		t.Fatalf("failed to write PID file: %v", err)
	}

	status, err := d.Status()
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}

	// The stale PID should not be reported as running because signal(0)
	// will fail for a non-existent process.
	if status.Running {
		t.Error("expected Running to be false for stale PID")
	}
	if status.PID != 0 {
		t.Errorf("expected PID 0 for stale PID, got %d", status.PID)
	}

	// The stale PID file should have been cleaned up.
	if _, err := os.Stat(pidPath); !os.IsNotExist(err) {
		t.Error("expected stale PID file to be removed")
	}
}

// TestDaemonBinding_Status_WithInvalidPidFile verifies that Status
// handles a PID file containing non-numeric content gracefully.
func TestDaemonBinding_Status_WithInvalidPidFile(t *testing.T) {
	d := newTestDaemonBinding(t)

	pidPath := filepath.Join(d.configDir, "qrdbd.pid")
	if err := os.WriteFile(pidPath, []byte("not-a-number"), 0o600); err != nil {
		t.Fatalf("failed to write PID file: %v", err)
	}

	status, err := d.Status()
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if status.Running {
		t.Error("expected Running to be false for invalid PID file")
	}
	if status.PID != 0 {
		t.Errorf("expected PID 0, got %d", status.PID)
	}
}

// ---------------------------------------------------------------------------
// GetLogs
// ---------------------------------------------------------------------------

// TestDaemonBinding_GetLogs_NoLogFile verifies that GetLogs returns an
// empty string when the log file does not exist.
func TestDaemonBinding_GetLogs_NoLogFile(t *testing.T) {
	d := newTestDaemonBinding(t)

	logs, err := d.GetLogs(100)
	if err != nil {
		t.Fatalf("GetLogs returned unexpected error: %v", err)
	}
	if logs != "" {
		t.Errorf("expected empty string, got %q", logs)
	}
}

// TestDaemonBinding_GetLogs_WithContent verifies that GetLogs returns
// the last N lines from an existing log file.
func TestDaemonBinding_GetLogs_WithContent(t *testing.T) {
	d := newTestDaemonBinding(t)

	logPath := filepath.Join(d.configDir, "qrdbd.log")
	content := "line1\nline2\nline3\nline4\nline5\n"
	if err := os.WriteFile(logPath, []byte(content), 0o600); err != nil {
		t.Fatalf("failed to write log file: %v", err)
	}

	// Request only the last 3 lines.
	logs, err := d.GetLogs(3)
	if err != nil {
		t.Fatalf("GetLogs returned unexpected error: %v", err)
	}

	expected := "line3\nline4\nline5"
	if logs != expected {
		t.Errorf("expected %q, got %q", expected, logs)
	}
}

// TestDaemonBinding_GetLogs_AllLines verifies that GetLogs returns all
// lines when maxLines exceeds the file length.
func TestDaemonBinding_GetLogs_AllLines(t *testing.T) {
	d := newTestDaemonBinding(t)

	logPath := filepath.Join(d.configDir, "qrdbd.log")
	content := "alpha\nbeta\n"
	if err := os.WriteFile(logPath, []byte(content), 0o600); err != nil {
		t.Fatalf("failed to write log file: %v", err)
	}

	logs, err := d.GetLogs(100)
	if err != nil {
		t.Fatalf("GetLogs returned unexpected error: %v", err)
	}

	expected := "alpha\nbeta"
	if logs != expected {
		t.Errorf("expected %q, got %q", expected, logs)
	}
}

// ---------------------------------------------------------------------------
// Stop
// ---------------------------------------------------------------------------

// TestDaemonBinding_Stop_NotRunning verifies that Stop returns a
// DaemonNotRunningError when no process is being tracked.
func TestDaemonBinding_Stop_NotRunning(t *testing.T) {
	d := newTestDaemonBinding(t)

	err := d.Stop()
	if err == nil {
		t.Fatal("expected error from Stop when not running")
	}

	var notRunning *DaemonNotRunningError
	if !errors.As(err, &notRunning) {
		t.Errorf("expected DaemonNotRunningError, got %T: %v", err, err)
	}
}

// TestDaemonBinding_Stop_NotRunning_ErrorMessage verifies the error
// message content of DaemonNotRunningError.
func TestDaemonBinding_Stop_NotRunning_ErrorMessage(t *testing.T) {
	d := newTestDaemonBinding(t)

	err := d.Stop()
	if err == nil {
		t.Fatal("expected error from Stop when not running")
	}

	expected := "qrdb: daemon is not running"
	if err.Error() != expected {
		t.Errorf("expected error message %q, got %q", expected, err.Error())
	}
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

// TestDaemonBinding_Startup_Shutdown verifies the startup and shutdown
// lifecycle hooks execute without error.
func TestDaemonBinding_Startup_Shutdown(t *testing.T) {
	log := testLogger(t)
	d := NewDaemonBinding(log, "")
	d.configDir = t.TempDir()

	ctx := context.Background()
	d.startup(ctx)

	if d.ctx != ctx {
		t.Error("expected ctx to be set after startup")
	}

	// shutdown with no tracked process should be a no-op.
	d.shutdown(ctx)
}

// TestDaemonBinding_Constructor verifies NewDaemonBinding returns a
// valid, non-nil binding with the logger set.
func TestDaemonBinding_Constructor(t *testing.T) {
	log := testLogger(t)
	d := NewDaemonBinding(log, "")

	if d == nil {
		t.Fatal("expected non-nil DaemonBinding")
	}
	if d.logger != log {
		t.Error("expected logger to be set")
	}
	if d.process.Load() != nil {
		t.Error("expected process to be nil initially")
	}
}
