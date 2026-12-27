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

//go:build qrdb_embedded && !integration

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ===========================================================================
// ClearSavedConfig
// ===========================================================================

// TestClearSavedConfig_RemoveError triggers the path where os.Remove fails
// with an error other than "not exist" (directory planted at file path).
func TestClearSavedConfig_RemoveError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	path, err := esb.configPath()
	if err != nil {
		t.Fatalf("configPath: %v", err)
	}

	// Plant a non-empty directory where the config file should be.
	// os.Remove on an empty directory succeeds on Linux, so we must add a
	// child file to make the directory non-empty, causing ENOTEMPTY.
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(path, "block"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile block: %v", err)
	}

	removeErr := esb.ClearSavedConfig()
	if removeErr == nil {
		t.Fatal("expected error when config path is a non-empty directory")
	}
	var cse *ConfigSaveError
	if !errors.As(removeErr, &cse) {
		t.Fatalf("expected ConfigSaveError, got %T: %v", removeErr, removeErr)
	}
}

// ===========================================================================
// saveConfig
// ===========================================================================

// TestSaveConfig_WriteError triggers the path where os.WriteFile fails
// because the config path is occupied by a directory.
func TestSaveConfig_WriteError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	path, err := esb.configPath()
	if err != nil {
		t.Fatalf("configPath: %v", err)
	}
	// Plant a directory at the file path.
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("MkdirAll to block write: %v", err)
	}

	cfg := &EmbeddedConfig{StorageBackend: "memory"}
	saveErr := esb.saveConfig(cfg)
	if saveErr == nil {
		t.Fatal("expected error when config file path is a directory")
	}
	var cse *ConfigSaveError
	if !errors.As(saveErr, &cse) {
		t.Fatalf("expected ConfigSaveError, got %T: %v", saveErr, saveErr)
	}
}

// ===========================================================================
// configPath
// ===========================================================================

// TestConfigPath_MkdirAllError exercises the branch where directory creation
// fails because a regular file blocks the intended parent path.
func TestConfigPath_MkdirAllError(t *testing.T) {
	// XDG_CONFIG_HOME pointed at a regular file makes MkdirAll("file/qrdb") fail.
	blockFile := filepath.Join(t.TempDir(), "block")
	if err := os.WriteFile(blockFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Setenv("XDG_CONFIG_HOME", blockFile)

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	_, err := esb.configPath()
	if err == nil {
		t.Fatal("expected error when MkdirAll cannot create config directory")
	}
	var dde *DataDirCreateError
	if !errors.As(err, &dde) {
		t.Fatalf("expected DataDirCreateError, got %T: %v", err, err)
	}
}

// ===========================================================================
// resolveDataDir
// ===========================================================================

// TestResolveDataDir_DefaultPath exercises the branch where cfg.DataDir is
// empty and the path is derived from os.UserConfigDir().
func TestResolveDataDir_DefaultPath(t *testing.T) {
	configHome := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", configHome)

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	got, err := esb.resolveDataDir(&EmbeddedConfig{DataDir: ""})
	if err != nil {
		t.Fatalf("resolveDataDir: %v", err)
	}
	if !strings.HasPrefix(got, configHome+string(filepath.Separator)) {
		t.Fatalf("expected data directory under %q, got %q", configHome, got)
	}
	if _, statErr := os.Stat(got); statErr != nil {
		t.Fatalf("expected returned directory to exist: %v", statErr)
	}
}

// TestResolveDataDir_ExplicitPath verifies that an explicit DataDir is used
// as-is after being created.
func TestResolveDataDir_ExplicitPath(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	explicit := filepath.Join(t.TempDir(), "explicit-data")
	got, err := esb.resolveDataDir(&EmbeddedConfig{DataDir: explicit})
	if err != nil {
		t.Fatalf("resolveDataDir: %v", err)
	}
	if got != explicit {
		t.Fatalf("expected %q, got %q", explicit, got)
	}
	if _, statErr := os.Stat(got); statErr != nil {
		t.Fatalf("expected explicit data dir to be created: %v", statErr)
	}
}

// ===========================================================================
// loadConfig
// ===========================================================================

// TestLoadConfig_ReadFileError exercises the path where the config path
// exists but cannot be read as a file. loadConfig must distinguish that from
// "no config saved yet": the first is a real fault the caller has to see, the
// second is the ordinary first-run case.
//
// The fault is a directory at the config path, which os.ReadFile rejects with
// ENOTDIR-class EISDIR for every uid. A mode-0000 file would not do: CI job
// containers run as root and read it successfully (testing-guidelines.md,
// Fault Injection).
func TestLoadConfig_ReadFileError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	path, err := esb.configPath()
	if err != nil {
		t.Fatalf("configPath: %v", err)
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("MkdirAll over the config path: %v", err)
	}

	_, loadErr := esb.loadConfig()
	if loadErr == nil {
		t.Fatal("expected error from loadConfig when the config path is unreadable")
	}
	var cle *ConfigLoadError
	if !errors.As(loadErr, &cle) {
		t.Fatalf("expected ConfigLoadError, got %T: %v", loadErr, loadErr)
	}
	var nsc *NoSavedConfigError
	if errors.As(loadErr, &nsc) {
		t.Fatal("an unreadable config was reported as no-saved-config")
	}
}
