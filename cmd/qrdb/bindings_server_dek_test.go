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
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// startEmbeddedForDEK starts the real embedded server (no fake key-wrap
// provider) in the given mode and returns its tenant binding.
func startEmbeddedForDEK(t *testing.T, cfg *EmbeddedConfig) *TenantBinding {
	t.Helper()
	b, _ := startStoppableEmbeddedForDEK(t, cfg)
	return b
}

// startStoppableEmbeddedForDEK is startEmbeddedForDEK that also returns the
// server, for a test that stops it and starts another on its data directory.
func startStoppableEmbeddedForDEK(t *testing.T, cfg *EmbeddedConfig) (*TenantBinding, *EmbeddedServerBinding) {
	t.Helper()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
	if err := esb.StartEmbedded(cfg); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	return NewTenantBinding(log, conn), esb
}

// embeddedDEKModes are the embedded server's two run modes, each on a store
// that survives a restart.
var embeddedDEKModes = []struct {
	name string
	cfg  func(dir string) *EmbeddedConfig
}{
	{"standalone", func(dir string) *EmbeddedConfig {
		return &EmbeddedConfig{StorageBackend: "pebble", DataDir: dir}
	}},
	{"raft", func(dir string) *EmbeddedConfig {
		return &EmbeddedConfig{StorageBackend: "pebble", DataDir: dir, RaftEnabled: true}
	}},
}

// systemKeyFile is the path of the desktop tenant's key file under dataDir.
func systemKeyFile(dataDir string) string {
	return filepath.Join(dataDir, defaultEmbeddedDEKKeyDir, tenantid.System)
}

// assertOnlyKeyFile fails unless the key directory holds the desktop
// tenant's file alone: no temporary file is left beside it.
func assertOnlyKeyFile(t *testing.T, dataDir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dataDir, defaultEmbeddedDEKKeyDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != tenantid.System {
		t.Fatalf("key directory holds %v, want only %q", entries, tenantid.System)
	}
}

// The first rotate on a fresh embedded server creates the tenant's key file,
// and a second start reads the same file: it is unchanged, and a ciphertext
// of the first run decrypts (#2874).
func TestEmbeddedServerBinding_DEKRotateCreatesKeyFile(t *testing.T) {
	for _, mode := range embeddedDEKModes {
		t.Run(mode.name, func(t *testing.T) {
			dataDir := t.TempDir()
			b, esb := startStoppableEmbeddedForDEK(t, mode.cfg(dataDir))
			if _, err := os.Stat(systemKeyFile(dataDir)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("key file before the first rotate: %v, want not exist", err)
			}
			st, err := b.DEKRotate("")
			if err != nil {
				t.Fatalf("first DEKRotate: %v", err)
			}
			if st.CurrentVersion != 1 {
				t.Fatalf("after rotate: current %d, want 1", st.CurrentVersion)
			}
			info, err := os.Stat(systemKeyFile(dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() != 32 {
				t.Fatalf("key file is %d bytes, want 32", info.Size())
			}
			if runtime.GOOS != "windows" && info.Mode() != 0o600 {
				t.Fatalf("key file mode %v, want 0600", info.Mode())
			}
			assertOnlyKeyFile(t, dataDir)
			key, err := os.ReadFile(systemKeyFile(dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(key, make([]byte, 32)) {
				t.Fatal("key file is all zeros")
			}
			cl, err := b.conn.loadClient()
			if err != nil {
				t.Fatal(err)
			}
			enc, err := cl.DEK().TenantDEKEncrypt(context.Background(), &transport.TenantDEKEncryptRequest{Plaintext: []byte("s3cret")})
			if err != nil {
				t.Fatalf("encrypt: %v", err)
			}
			if err := esb.StopEmbedded(); err != nil {
				t.Fatalf("StopEmbedded: %v", err)
			}

			b = startEmbeddedForDEK(t, mode.cfg(dataDir))
			if cl, err = b.conn.loadClient(); err != nil {
				t.Fatal(err)
			}
			dec, err := cl.DEK().TenantDEKDecrypt(context.Background(), &transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext})
			if err != nil {
				t.Fatalf("decrypt after restart: %v", err)
			}
			if string(dec.Plaintext) != "s3cret" {
				t.Fatalf("decrypt after restart = %q", dec.Plaintext)
			}
			if st, err = b.DEKRotate(""); err != nil {
				t.Fatalf("DEKRotate after restart: %v", err)
			}
			if st.CurrentVersion != 2 {
				t.Fatalf("after restart and rotate: current %d, want 2", st.CurrentVersion)
			}
			again, err := os.ReadFile(systemKeyFile(dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(key, again) {
				t.Fatal("the key file changed across the restart")
			}
		})
	}
}

// Rotations racing on a fresh server share one key file.
func TestEmbeddedServerBinding_DEKRotateConcurrentFirst(t *testing.T) {
	dataDir := t.TempDir()
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	const n = 4
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { _, errs[i] = b.DEKRotate("") })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("concurrent DEKRotate: %v", err)
	}
	st, err := b.DEKStatus("")
	if err != nil {
		t.Fatal(err)
	}
	if st.CurrentVersion != n {
		t.Fatalf("current %d, want %d", st.CurrentVersion, n)
	}
	assertOnlyKeyFile(t, dataDir)
}

// An existing key file is kept byte for byte.
func TestEmbeddedServerBinding_DEKRotateKeepsExistingKeyFile(t *testing.T) {
	dataDir := t.TempDir()
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	want := bytes.Repeat([]byte{0x5a}, 32)
	if err := os.WriteFile(systemKeyFile(dataDir), want, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DEKRotate(""); err != nil {
		t.Fatalf("DEKRotate: %v", err)
	}
	got, err := os.ReadFile(systemKeyFile(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("the existing key file was changed")
	}
}

// A key file of the wrong size or mode is refused and left as it is, and no
// version is minted.
func TestEmbeddedServerBinding_DEKRotateRefusesInvalidKeyFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		mode fs.FileMode
	}{
		{"empty", 0, 0o600},
		{"short", 31, 0o600},
		{"long", 33, 0o600},
		{"group readable", 32, 0o640},
		{"world readable", 32, 0o644},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mode != 0o600 && runtime.GOOS == "windows" {
				t.Skip("Windows reports no owner-only mode")
			}
			dataDir := t.TempDir()
			b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
			want := bytes.Repeat([]byte{0x5a}, tc.size)
			if err := os.WriteFile(systemKeyFile(dataDir), want, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(systemKeyFile(dataDir), tc.mode); err != nil {
				t.Fatal(err)
			}
			_, err := b.DEKRotate("")
			var invalid *DEKKeyFileInvalidError
			if !errors.As(err, &invalid) {
				t.Fatalf("err = %v, want *DEKKeyFileInvalidError", err)
			}
			if invalid.Size != int64(tc.size) || invalid.Path != systemKeyFile(dataDir) {
				t.Fatalf("refusal names %q, %d bytes", invalid.Path, invalid.Size)
			}
			got, err := os.ReadFile(systemKeyFile(dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatal("the refused key file was changed")
			}
			st, err := b.DEKStatus("")
			if err != nil {
				t.Fatal(err)
			}
			if st.CurrentVersion != 0 {
				t.Fatalf("a refused rotate minted version %d", st.CurrentVersion)
			}
		})
	}
}

// A key file lost while the tenant holds keys, in its default keyring or
// named, is not replaced: a new one could not unwrap them.
func TestEmbeddedServerBinding_DEKRotateRefusesLostKeyFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		mint func(b *TenantBinding, esb *EmbeddedServerBinding) error
	}{
		{"default keyring", func(b *TenantBinding, _ *EmbeddedServerBinding) error {
			_, err := b.DEKRotate("")
			return err
		}},
		{"named key", func(_ *TenantBinding, esb *EmbeddedServerBinding) error {
			_, err := esb.svcNode.DEK.CreateKey(context.Background(), "", "orders")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			b, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
			provisionTenantKEK(t, filepath.Join(dataDir, defaultEmbeddedDEKKeyDir), tenantid.System)
			if err := tc.mint(b, esb); err != nil {
				t.Fatalf("mint: %v", err)
			}
			if err := os.Remove(systemKeyFile(dataDir)); err != nil {
				t.Fatal(err)
			}
			_, err := b.DEKRotate("")
			var missing *DEKKeyFileMissingError
			if !errors.As(err, &missing) {
				t.Fatalf("err = %v, want *DEKKeyFileMissingError", err)
			}
			if _, err := os.Stat(systemKeyFile(dataDir)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("key file after the refusal: %v, want not exist", err)
			}
		})
	}
}

// A rotate naming another tenant is refused before any key file is created.
func TestEmbeddedServerBinding_DEKRotateOtherTenantCreatesNothing(t *testing.T) {
	dataDir := t.TempDir()
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	_, err := b.DEKRotate("someone-else")
	var cross *dek.CrossTenantError
	if !errors.As(err, &cross) {
		t.Fatalf("err = %v, want *dek.CrossTenantError", err)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, defaultEmbeddedDEKKeyDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a refused rotate left %v in the key directory", entries)
	}
}

// rotateNamedDEK rotates the desktop tenant's named key through the client.
func rotateNamedDEK(t *testing.T, b *TenantBinding, keyName string) (*transport.TenantDEKStatusResponse, error) {
	t.Helper()
	cl, err := b.conn.loadClient()
	if err != nil {
		t.Fatal(err)
	}
	return cl.DEK().TenantDEKRotate(context.Background(), &transport.TenantDEKRequest{KeyName: keyName})
}

// Rotating a named key adds a version to that key alone and keeps the key
// file byte for byte; once the file is lost, it is refused and not replaced.
func TestEmbeddedServerBinding_DEKRotateNamedKey(t *testing.T) {
	dataDir := t.TempDir()
	b, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	if _, err := b.DEKRotate(""); err != nil {
		t.Fatalf("DEKRotate: %v", err)
	}
	if _, err := esb.svcNode.DEK.CreateKey(context.Background(), "", "orders"); err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	want, err := os.ReadFile(systemKeyFile(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	st, err := rotateNamedDEK(t, b, "orders")
	if err != nil {
		t.Fatalf("rotate the named key: %v", err)
	}
	if st.KeyName != "orders" || st.CurrentVersion != 2 || len(st.Versions) != 2 {
		t.Fatalf("after rotate: key %q, current %d, %d versions; want orders, 2, 2", st.KeyName, st.CurrentVersion, len(st.Versions))
	}
	def, err := b.DEKStatus("")
	if err != nil {
		t.Fatal(err)
	}
	if def.CurrentVersion != 1 {
		t.Fatalf("default keyring at version %d, want 1", def.CurrentVersion)
	}
	got, err := os.ReadFile(systemKeyFile(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("rotating a named key changed the key file")
	}
	assertOnlyKeyFile(t, dataDir)

	if err := os.Remove(systemKeyFile(dataDir)); err != nil {
		t.Fatal(err)
	}
	_, err = rotateNamedDEK(t, b, "orders")
	var missing *DEKKeyFileMissingError
	if !errors.As(err, &missing) {
		t.Fatalf("rotate with the key file lost: err = %v, want *DEKKeyFileMissingError", err)
	}
	if _, err := os.Stat(systemKeyFile(dataDir)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("key file after the refusal: %v, want not exist", err)
	}
}

// Rotating a name the tenant does not hold is refused by the service and
// creates no key file.
func TestEmbeddedServerBinding_DEKRotateUnknownNameCreatesNothing(t *testing.T) {
	dataDir := t.TempDir()
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	_, err := rotateNamedDEK(t, b, "orders")
	var unknown *dek.UnknownKeyError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v, want *dek.UnknownKeyError", err)
	}
	if unknown.KeyName != "orders" {
		t.Fatalf("refusal names key %q, want orders", unknown.KeyName)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, defaultEmbeddedDEKKeyDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a refused rotate left %v in the key directory", entries)
	}
}

// The key file is never created outside the key directory, through a
// tenant's name or a link, and a key directory that is gone is an error.
func TestEnsureEmbeddedDEKKeyFile_Refusals(t *testing.T) {
	for _, name := range []string{"", ".", "..", "../escape", "a/b"} {
		t.Run("name "+name, func(t *testing.T) {
			dataDir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dataDir, "keys"), 0o700); err != nil {
				t.Fatal(err)
			}
			err := ensureEmbeddedDEKKeyFile(dataDir, "keys", name, false)
			var fe *DEKKeyFileError
			if !errors.As(err, &fe) || !errors.Is(err, fs.ErrInvalid) {
				t.Fatalf("err = %v, want *DEKKeyFileError over fs.ErrInvalid", err)
			}
		})
	}
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, dataDir, outside string)
	}{
		{"key directory missing", func(*testing.T, string, string) {}},
		{"key directory linked outside", func(t *testing.T, dataDir, outside string) {
			if err := os.Symlink(outside, filepath.Join(dataDir, "keys")); err != nil {
				t.Fatal(err)
			}
		}},
		{"key file a dangling link", func(t *testing.T, dataDir, _ string) {
			if err := os.Mkdir(filepath.Join(dataDir, "keys"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("gone", filepath.Join(dataDir, "keys", "acme")); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir, outside := t.TempDir(), t.TempDir()
			tc.prepare(t, dataDir, outside)
			err := ensureEmbeddedDEKKeyFile(dataDir, "keys", "acme", false)
			var fe *DEKKeyFileError
			if !errors.As(err, &fe) {
				t.Fatalf("err = %v, want *DEKKeyFileError", err)
			}
			entries, err := os.ReadDir(outside)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("%v created outside the data directory", entries)
			}
		})
	}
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
