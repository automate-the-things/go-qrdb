//go:build qrdb_embedded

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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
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
	type invalidFile struct {
		name string
		size int
		mode fs.FileMode
	}
	cases := []invalidFile{
		{"empty", 0, 0o600},
		{"short", 31, 0o600},
		{"long", 33, 0o600},
	}
	// Windows reports no owner-only mode, so a file cannot have a wrong one.
	if runtime.GOOS != "windows" {
		cases = append(cases,
			invalidFile{"group readable", 32, 0o640},
			invalidFile{"world readable", 32, 0o644})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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
		name    string
		keyName string // the named key mint creates, if any
		mint    func(b *TenantBinding, esb *EmbeddedServerBinding) error
	}{
		{"default keyring", "", func(b *TenantBinding, _ *EmbeddedServerBinding) error {
			_, err := b.DEKRotate("")
			return err
		}},
		{"named key", "orders", func(_ *TenantBinding, esb *EmbeddedServerBinding) error {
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
			if tc.keyName != "" {
				_, err = rotateNamedDEK(t, b, tc.keyName)
				missing = nil
				if !errors.As(err, &missing) {
					t.Fatalf("rotate %q: err = %v, want *DEKKeyFileMissingError", tc.keyName, err)
				}
			}
			if _, err := os.Stat(systemKeyFile(dataDir)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("key file after the refusal: %v, want not exist", err)
			}
		})
	}
}

// rotateNamedDEK rotates the desktop tenant's named key through the embedded
// client, the path that reaches the server's DEK service.
func rotateNamedDEK(t *testing.T, b *TenantBinding, keyName string) (*transport.TenantDEKStatusResponse, error) {
	t.Helper()
	cl, err := b.conn.loadClient()
	if err != nil {
		t.Fatal(err)
	}
	return cl.DEK().TenantDEKRotate(context.Background(), &transport.TenantDEKRequest{KeyName: keyName})
}

// A named key rotates on its own: the default keyring gets no version and the
// key file stays as it is.
func TestEmbeddedServerBinding_DEKRotateNamedKey(t *testing.T) {
	for _, mode := range embeddedDEKModes {
		t.Run(mode.name, func(t *testing.T) {
			dataDir := t.TempDir()
			b := startEmbeddedForDEK(t, mode.cfg(dataDir))
			provisionTenantKEK(t, filepath.Join(dataDir, defaultEmbeddedDEKKeyDir), tenantid.System)
			want, err := os.ReadFile(systemKeyFile(dataDir))
			if err != nil {
				t.Fatal(err)
			}
			cl, err := b.conn.loadClient()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := cl.DEK().TenantDEKCreateKey(context.Background(), &transport.TenantDEKKeyRequest{KeyName: "orders"}); err != nil {
				t.Fatalf("create key: %v", err)
			}
			st, err := rotateNamedDEK(t, b, "orders")
			if err != nil {
				t.Fatalf("rotate named key: %v", err)
			}
			if st.KeyName != "orders" || st.CurrentVersion != 2 {
				t.Fatalf("after rotate: key %q current %d, want \"orders\" 2", st.KeyName, st.CurrentVersion)
			}
			def, err := b.DEKStatus("")
			if err != nil {
				t.Fatal(err)
			}
			if def.CurrentVersion != 0 {
				t.Fatalf("rotating a named key left the default keyring at version %d, want 0", def.CurrentVersion)
			}
			got, err := os.ReadFile(systemKeyFile(dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatal("rotating a named key changed the key file")
			}
			assertOnlyKeyFile(t, dataDir)
		})
	}
}

// Rotating a named key that does not exist is refused before any key file is
// created.
func TestEmbeddedServerBinding_DEKRotateUnknownNamedKeyCreatesNothing(t *testing.T) {
	dataDir := t.TempDir()
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	_, err := rotateNamedDEK(t, b, "orders")
	var unknown *dek.UnknownKeyError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v, want *dek.UnknownKeyError", err)
	}
	if _, err := os.Stat(systemKeyFile(dataDir)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("key file after the refusal: %v, want not exist", err)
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

// The key file is never created outside the key directory, through a
// tenant's name or a link, and a key directory that is gone is an error.
func TestEnsureEmbeddedDEKKeyFile_Refusals(t *testing.T) {
	for _, name := range []string{"", ".", "..", "../escape", "a/b"} {
		t.Run("name "+name, func(t *testing.T) {
			dataDir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dataDir, "keys"), 0o700); err != nil {
				t.Fatal(err)
			}
			err := ensureEmbeddedDEKKeyFile(dataDir, "keys", name, false, syncEmbeddedDEKKeyDir)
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
			err := ensureEmbeddedDEKKeyFile(dataDir, "keys", "acme", false, syncEmbeddedDEKKeyDir)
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

// dekFirstWrites are the operations, besides Rotate, that store a tenant's
// first wrapped version.
var dekFirstWrites = []struct {
	name string
	run  func(svc service.DEKServicer) error
}{
	{"encrypt", func(svc service.DEKServicer) error {
		_, err := svc.Encrypt(context.Background(), "", "", []byte("s3cret"), nil)
		return err
	}},
	{"create key", func(svc service.DEKServicer) error {
		_, err := svc.CreateKey(context.Background(), "", "orders")
		return err
	}},
}

// assertNoWrappedVersion fails when the desktop tenant holds a key.
func assertNoWrappedVersion(t *testing.T, svc service.DEKServicer) {
	t.Helper()
	st, err := svc.Status(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	named, err := svc.ListKeys(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Versions) != 0 || len(named) != 0 {
		t.Fatalf("the tenant holds %d default versions and %d named keys, want none", len(st.Versions), len(named))
	}
}

// While a rotate has published the key file and its directory sync is still
// open, no other operation stores a version wrapped under the file.
func TestEmbeddedDEKService_FirstWriteWaitsForKeyFileSync(t *testing.T) {
	for _, tc := range dekFirstWrites {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			_, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
			svc := newEmbeddedDEKService(esb.svcNode.DEK, dataDir, defaultEmbeddedDEKKeyDir)
			opened, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			svc.syncDir = func(root *os.Root, dataDir, keyDir string) error {
				once.Do(func() {
					close(opened)
					<-release
				})
				return syncEmbeddedDEKKeyDir(root, dataDir, keyDir)
			}
			var wg sync.WaitGroup
			var rotateErr, writeErr error
			wg.Go(func() { _, rotateErr = svc.Rotate(context.Background(), "", "") })
			<-opened
			if _, err := os.Stat(systemKeyFile(dataDir)); err != nil {
				t.Errorf("key file while its sync is open: %v", err)
			}
			written := make(chan struct{})
			wg.Go(func() {
				defer close(written)
				writeErr = tc.run(svc)
			})
			select {
			case <-written:
				t.Errorf("%s returned (%v) while the key file's sync was open", tc.name, writeErr)
			case <-time.After(300 * time.Millisecond):
			}
			close(release)
			wg.Wait()
			if err := errors.Join(rotateErr, writeErr); err != nil {
				t.Fatalf("after the sync: %v", err)
			}
			assertOnlyKeyFile(t, dataDir)
		})
	}
}

// After a rotate that published the key file and failed to sync it, the next
// operation syncs it before it stores a version, and stores none when that
// fails too.
func TestEmbeddedDEKService_FirstWriteAfterFailedKeyFileSync(t *testing.T) {
	for _, tc := range dekFirstWrites {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			_, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
			svc := newEmbeddedDEKService(esb.svcNode.DEK, dataDir, defaultEmbeddedDEKKeyDir)
			errSync := errors.New("sync failed")
			svc.syncDir = func(*os.Root, string, string) error { return errSync }
			if _, err := svc.Rotate(context.Background(), "", ""); !errors.Is(err, errSync) {
				t.Fatalf("Rotate: err = %v, want the sync error", err)
			}
			if _, err := os.Stat(systemKeyFile(dataDir)); err != nil {
				t.Fatalf("key file after the failed sync: %v", err)
			}
			err := tc.run(svc)
			var fe *DEKKeyFileError
			if !errors.As(err, &fe) || !errors.Is(err, errSync) {
				t.Errorf("%s: err = %v, want *DEKKeyFileError over the sync error", tc.name, err)
			} else if fe.Path != systemKeyFile(dataDir) {
				t.Errorf("refusal names %q, want %q", fe.Path, systemKeyFile(dataDir))
			}
			assertNoWrappedVersion(t, svc)

			synced := 0
			svc.syncDir = func(root *os.Root, dataDir, keyDir string) error {
				synced++
				return syncEmbeddedDEKKeyDir(root, dataDir, keyDir)
			}
			if err := tc.run(svc); err != nil {
				t.Fatalf("%s once the sync works: %v", tc.name, err)
			}
			if synced == 0 {
				t.Fatalf("%s stored a version without syncing the key file", tc.name)
			}
		})
	}
}

// RewrapKey stores a new wrapping, so it needs the synced file as well; what
// stores no version, or is refused for the key's own state, does not.
func TestEmbeddedDEKService_SyncOnlyBeforeAWrappedVersion(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	_, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
	svc := newEmbeddedDEKService(esb.svcNode.DEK, dataDir, defaultEmbeddedDEKKeyDir)
	if _, err := svc.Rotate(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"orders", "gone"} {
		if _, err := svc.CreateKey(ctx, "", name); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc.DestroyKey(ctx, "", "gone"); err != nil {
		t.Fatal(err)
	}
	errSync := errors.New("sync failed")
	svc.syncDir = func(*os.Root, string, string) error { return errSync }

	for _, name := range []string{"", "orders"} {
		if _, err := svc.RewrapKey(ctx, "", name, 1); !errors.Is(err, errSync) {
			t.Errorf("RewrapKey(%q): err = %v, want the sync error", name, err)
		}
		if _, err := svc.Encrypt(ctx, "", name, []byte("s3cret"), nil); err != nil {
			t.Errorf("Encrypt(%q) under an existing version: %v", name, err)
		}
	}
	var destroyed *dek.KeyDestroyedError
	if _, err := svc.RewrapKey(ctx, "", "gone", 1); !errors.As(err, &destroyed) {
		t.Errorf("RewrapKey of a destroyed key: err = %v, want *dek.KeyDestroyedError", err)
	}
	var exists *dek.KeyExistsError
	if _, err := svc.CreateKey(ctx, "", "orders"); !errors.As(err, &exists) {
		t.Errorf("CreateKey of a taken name: err = %v, want *dek.KeyExistsError", err)
	}
	var cross *dek.CrossTenantError
	if _, err := svc.Encrypt(ctx, "someone-else", "", []byte("s3cret"), nil); !errors.As(err, &cross) {
		t.Errorf("Encrypt for another tenant: err = %v, want *dek.CrossTenantError", err)
	}

	svc.syncDir = syncEmbeddedDEKKeyDir
	for _, name := range []string{"", "orders"} {
		if _, err := svc.RewrapKey(ctx, "", name, 1); err != nil {
			t.Errorf("RewrapKey(%q) once the sync works: %v", name, err)
		}
	}
}

// Rotating a disabled or a destroyed named key answers with the key's own
// error whatever the key file is, and leaves the file alone.
func TestEmbeddedServerBinding_DEKRotateUnusableNamedKey(t *testing.T) {
	ends := []struct {
		name string
		end  func(svc service.DEKServicer) error
		is   func(err error) bool
	}{
		{"disabled", func(svc service.DEKServicer) error {
			_, err := svc.DisableKey(context.Background(), "", "orders")
			return err
		}, func(err error) bool {
			var disabled *dek.KeyDisabledError
			return errors.As(err, &disabled)
		}},
		{"destroyed", func(svc service.DEKServicer) error {
			_, err := svc.DestroyKey(context.Background(), "", "orders")
			return err
		}, func(err error) bool {
			var destroyed *dek.KeyDestroyedError
			return errors.As(err, &destroyed)
		}},
	}
	files := []struct {
		name    string
		content []byte // nil removes the file
	}{
		{"missing file", nil},
		{"invalid file", []byte("short")},
	}
	for _, e := range ends {
		for _, f := range files {
			t.Run(e.name+" "+f.name, func(t *testing.T) {
				dataDir := t.TempDir()
				b, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
				provisionTenantKEK(t, filepath.Join(dataDir, defaultEmbeddedDEKKeyDir), tenantid.System)
				if _, err := esb.svcNode.DEK.CreateKey(context.Background(), "", "orders"); err != nil {
					t.Fatalf("create key: %v", err)
				}
				if err := e.end(esb.svcNode.DEK); err != nil {
					t.Fatalf("%s: %v", e.name, err)
				}
				if err := os.Remove(systemKeyFile(dataDir)); err != nil {
					t.Fatal(err)
				}
				if f.content != nil {
					if err := os.WriteFile(systemKeyFile(dataDir), f.content, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := rotateNamedDEK(t, b, "orders"); !e.is(err) {
					t.Fatalf("err = %v, want the %s key's own error", err, e.name)
				}
				got, err := os.ReadFile(systemKeyFile(dataDir))
				if f.content == nil {
					if !errors.Is(err, fs.ErrNotExist) {
						t.Fatalf("key file after the refusal: %v, want not exist", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, f.content) {
					t.Fatal("the refused rotate changed the key file")
				}
			})
		}
	}
}

// A destroyed named key holds nothing a key file could unwrap, so a tenant
// that has no other key gets a new file; a disabled key still needs its own.
func TestEmbeddedServerBinding_DEKRotateLostKeyFileNamedKeyState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		end     func(svc service.DEKServicer) error
		refused bool
	}{
		{"destroyed", func(svc service.DEKServicer) error {
			_, err := svc.DestroyKey(context.Background(), "", "orders")
			return err
		}, false},
		{"disabled", func(svc service.DEKServicer) error {
			_, err := svc.DisableKey(context.Background(), "", "orders")
			return err
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			b, esb := startStoppableEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir})
			provisionTenantKEK(t, filepath.Join(dataDir, defaultEmbeddedDEKKeyDir), tenantid.System)
			if _, err := esb.svcNode.DEK.CreateKey(context.Background(), "", "orders"); err != nil {
				t.Fatalf("create key: %v", err)
			}
			if err := tc.end(esb.svcNode.DEK); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if err := os.Remove(systemKeyFile(dataDir)); err != nil {
				t.Fatal(err)
			}
			st, err := b.DEKRotate("")
			if tc.refused {
				var missing *DEKKeyFileMissingError
				if !errors.As(err, &missing) {
					t.Fatalf("err = %v, want *DEKKeyFileMissingError", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("DEKRotate: %v", err)
			}
			if st.CurrentVersion != 1 {
				t.Fatalf("after rotate: current %d, want 1", st.CurrentVersion)
			}
			assertOnlyKeyFile(t, dataDir)
		})
	}
}

// A key directory named through a link and back up is one directory for the
// start, the rotate and the key-wrap provider: the one the cleaned path names.
func TestEmbeddedServerBinding_DEKKeyDirParentComponent(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "elsewhere", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("elsewhere", "deep"), filepath.Join(dataDir, "alias")); err != nil {
		t.Fatal(err)
	}
	b := startEmbeddedForDEK(t, &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir, DEKKeyDir: "alias/../keys"})
	if _, err := os.Stat(filepath.Join(dataDir, "elsewhere", "keys")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("key directory beside the link's target: %v, want not exist", err)
	}
	st, err := b.DEKRotate("")
	if err != nil {
		t.Fatalf("DEKRotate: %v", err)
	}
	if st.CurrentVersion != 1 {
		t.Fatalf("after rotate: current %d, want 1", st.CurrentVersion)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "keys", tenantid.System)); err != nil {
		t.Fatalf("key file: %v", err)
	}
}
