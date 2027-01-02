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
	"os"
	"path/filepath"
	"testing"
)

// TestCleanupPIDFile_ConfigDirError exercises the error path in cleanupPIDFile
// by making os.UserConfigDir() return an error (unset HOME and XDG_CONFIG_HOME).
func TestCleanupPIDFile_ConfigDirError(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("XDG_CONFIG_HOME", "")

	log := testLogger(t)
	d := NewDaemonBinding(log, "")
	// configDir is empty — resolveConfigDir will call os.UserConfigDir() which
	// fails when both HOME and XDG_CONFIG_HOME are unset on Linux.
	d.cleanupPIDFile() // must not panic
}

// TestCleanupPIDFile_MkdirAllError exercises the error path where configDir is
// set but MkdirAll fails.
func TestCleanupPIDFile_MkdirAllError(t *testing.T) {
	blockFile := filepath.Join(t.TempDir(), "block")
	if err := os.WriteFile(blockFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	log := testLogger(t)
	d := NewDaemonBinding(log, "")
	d.configDir = blockFile + "/sub" // sub-path of a regular file fails MkdirAll

	d.cleanupPIDFile() // must not panic
}
