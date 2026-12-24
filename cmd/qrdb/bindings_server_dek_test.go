//go:build qrdb_embedded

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

package main

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// startEmbeddedForDEK starts the real embedded server (no fake key-wrap
// provider) in the given mode and returns its tenant binding.
func startEmbeddedForDEK(t *testing.T, cfg *EmbeddedConfig) *TenantBinding {
	t.Helper()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
	if err := esb.StartEmbedded(cfg); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	return NewTenantBinding(log, conn)
}

// provisionTenantKEK writes the 32-byte key file the built-in "software"
// key-wrap provider wraps the tenant's DEK versions under, as an operator
// does for qrdbd's --dek-key-dir.
func provisionTenantKEK(t *testing.T, keyDir, tenantID string) {
	t.Helper()
	if err := os.MkdirAll(keyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(keyDir, tenantID), kek, 0o600); err != nil {
		t.Fatal(err)
	}
}

// The desktop's Rotate action on an embedded profile mints a tenant DEK
// version through the same software keyring qrdbd uses, its key directory
// under the profile's data directory -- standalone and raft (#2011 P1 #2).
func TestEmbeddedServerBinding_DEKRotateRealKeyring(t *testing.T) {
	for _, mode := range []struct {
		name string
		cfg  func(dir string) *EmbeddedConfig
	}{
		{"standalone", func(dir string) *EmbeddedConfig {
			return &EmbeddedConfig{StorageBackend: "memory", DataDir: dir}
		}},
		{"raft", func(dir string) *EmbeddedConfig {
			return &EmbeddedConfig{StorageBackend: "pebble", DataDir: dir, RaftEnabled: true}
		}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dataDir := t.TempDir()
			b := startEmbeddedForDEK(t, mode.cfg(dataDir))
			st, err := b.DEKStatus("")
			if err != nil {
				t.Fatalf("DEKStatus: %v", err)
			}
			provisionTenantKEK(t, filepath.Join(dataDir, defaultEmbeddedDEKKeyDir), st.TenantID)

			if st, err = b.DEKRotate(""); err != nil {
				t.Fatalf("DEKRotate: %v", err)
			}
			if st.CurrentVersion != 1 || len(st.Versions) != 1 {
				t.Fatalf("after rotate: current %d, %d versions; want 1, 1", st.CurrentVersion, len(st.Versions))
			}
			if st, err = b.DEKRotate(""); err != nil {
				t.Fatalf("second DEKRotate: %v", err)
			}
			if st.CurrentVersion != 2 {
				t.Fatalf("after second rotate: current %d, want 2", st.CurrentVersion)
			}
		})
	}
}

// EmbeddedConfig.DEKKeyDir names the key directory relative to the data
// directory.
func TestEmbeddedServerBinding_DEKKeyDirConfigured(t *testing.T) {
	dataDir := t.TempDir()
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir, DEKKeyDir: "keys/tenant"})
	st, err := b.DEKStatus("")
	if err != nil {
		t.Fatalf("DEKStatus: %v", err)
	}
	provisionTenantKEK(t, filepath.Join(dataDir, "keys", "tenant"), st.TenantID)
	if st, err = b.DEKRotate(""); err != nil {
		t.Fatalf("DEKRotate: %v", err)
	}
	if st.CurrentVersion != 1 {
		t.Fatalf("after rotate: current %d, want 1", st.CurrentVersion)
	}
}

// A key directory outside the data directory refuses the start.
func TestEmbeddedServerBinding_DEKKeyDirOutsideDataDir(t *testing.T) {
	for _, dir := range []string{"../keys", "/etc/qrdb-keys"} {
		t.Run(dir, func(t *testing.T) {
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			log := testLogger(t)
			conn := NewConnectionBinding(log)
			esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
			err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", DataDir: t.TempDir(), DEKKeyDir: dir})
			if err == nil {
				_ = esb.StopEmbedded()
				t.Fatal("StartEmbedded accepted a key directory outside the data directory")
			}
			var outside *DEKKeyDirOutsideDataDirError
			if !errors.As(err, &outside) {
				t.Fatalf("err = %v, want *DEKKeyDirOutsideDataDirError", err)
			}
		})
	}
}
