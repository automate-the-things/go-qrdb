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

package homestore_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine/homestore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// testEncryptor returns an at-rest Encryptor over a real, initialized
// in-memory storage barrier.
func testEncryptor(t *testing.T) *atrest.Encryptor {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("homestore-test-barrier"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "homestore/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := barrier.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize barrier: %v", err)
	}
	return atrest.New(barrier)
}

func testCache(t *testing.T) *pebble.Cache {
	t.Helper()
	cache := pebble.NewCache(8 << 20)
	t.Cleanup(cache.Unref)
	return cache
}

func mustPut(t *testing.T, stg storage.Storage, key, value string) {
	t.Helper()
	if err := stg.Set([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Set(%q): %v", key, err)
	}
}

func mustGet(t *testing.T, stg storage.Storage, key, want string) {
	t.Helper()
	got, err := stg.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if string(got) != want {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

func TestBackend_MapsEveryNodeBackendToAHomeBackend(t *testing.T) {
	cases := []struct {
		node database.BackendType
		want database.BackendType
	}{
		{database.BackendMemory, database.BackendMemory},
		{database.BackendPebble, database.BackendPebble},
		{database.BackendFile, database.BackendPebble},
		{database.BackendObjstore, database.BackendPebble},
	}
	for _, tc := range cases {
		got, err := homestore.Backend(tc.node)
		if err != nil {
			t.Fatalf("Backend(%q): %v", tc.node, err)
		}
		if got != tc.want {
			t.Errorf("Backend(%q) = %q, want %q", tc.node, got, tc.want)
		}
	}
}

func TestBackend_UnknownNodeBackendIsRefused(t *testing.T) {
	got, err := homestore.Backend("tape")
	var unsupported *localengine.UnsupportedLocalBackendError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Backend(tape) error = %T (%v), want *localengine.UnsupportedLocalBackendError", err, err)
	}
	if unsupported.Backend != "tape" {
		t.Errorf("UnsupportedLocalBackendError.Backend = %q, want tape", unsupported.Backend)
	}
	if got != "" {
		t.Errorf("Backend(tape) = %q, want empty", got)
	}
}

func TestOpen_UnknownNodeBackendIsRefused(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "home")
	stg, err := homestore.Open("tape", dir, nil, nil)
	var unsupported *localengine.UnsupportedLocalBackendError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Open(tape) error = %T (%v), want *localengine.UnsupportedLocalBackendError", err, err)
	}
	if stg != nil {
		t.Fatal("Open(tape) returned a store")
	}
	if _, statErr := os.Stat(dir); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("Open(tape) touched the home directory: stat = %v", statErr)
	}
}

func TestOpen_MemoryNodeIsAnInMemoryHomeThatWritesNoFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "home")
	stg, err := homestore.Open(database.BackendMemory, dir, nil, nil)
	if err != nil {
		t.Fatalf("Open(memory): %v", err)
	}
	defer func() { _ = stg.Close() }()
	mustPut(t, stg, "k", "v")
	mustGet(t, stg, "k", "v")
	if _, statErr := os.Stat(dir); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("memory home created its directory: stat = %v", statErr)
	}
}

func TestOpen_DiskNodeOpensADurablePebbleHome(t *testing.T) {
	for _, node := range []database.BackendType{database.BackendPebble, database.BackendFile, database.BackendObjstore} {
		t.Run(string(node), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "home")
			cache := testCache(t)
			stg, err := homestore.Open(node, dir, nil, cache)
			if err != nil {
				t.Fatalf("Open(%s): %v", node, err)
			}
			mustPut(t, stg, "greeting", "hello")
			if err := stg.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if info, err := os.Stat(filepath.Join(dir, "pebble")); err != nil || !info.IsDir() {
				t.Fatalf("pebble directory under the home: %v", err)
			}

			reopened, err := homestore.Open(node, dir, nil, cache)
			if err != nil {
				t.Fatalf("reopen(%s): %v", node, err)
			}
			defer func() { _ = reopened.Close() }()
			mustGet(t, reopened, "greeting", "hello")
		})
	}
}

func TestOpen_DiskNodeWithoutAHomeDirIsALocalStorageError(t *testing.T) {
	stg, err := homestore.Open(database.BackendPebble, "", nil, nil)
	var local *localengine.LocalStorageError
	if !errors.As(err, &local) {
		t.Fatalf("Open(pebble, \"\") error = %T (%v), want *localengine.LocalStorageError", err, err)
	}
	if local.Backend != database.BackendPebble {
		t.Errorf("LocalStorageError.Backend = %q, want pebble", local.Backend)
	}
	if stg != nil {
		t.Fatal("Open without a home directory returned a store")
	}
}

func TestOpen_PebbleOpenFailureIsALocalStorageError(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "home")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A regular file where Pebble needs its directory: the open itself fails.
	if err := os.WriteFile(filepath.Join(dir, "pebble"), []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	stg, err := homestore.Open(database.BackendPebble, dir, nil, nil)
	var local *localengine.LocalStorageError
	if !errors.As(err, &local) {
		if stg != nil {
			_ = stg.Close()
		}
		t.Fatalf("Open over a file named pebble: error = %T (%v), want *localengine.LocalStorageError", err, err)
	}
}

func TestOpen_EncryptedHomeWritesNoPlaintextAndReopens(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "home")
	enc := testEncryptor(t)
	stg, err := homestore.Open(database.BackendPebble, dir, enc, testCache(t))
	if err != nil {
		t.Fatalf("Open(encrypted): %v", err)
	}
	const secret = "tenant-home-secret-value-0123456789"
	mustPut(t, stg, "secret", secret)
	if s, ok := stg.(storage.Syncer); ok {
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err = filepath.WalkDir(filepath.Join(dir, "pebble"), func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(raw, []byte(secret)) {
			t.Errorf("%s holds the value in plaintext", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk pebble dir: %v", err)
	}

	reopened, err := homestore.Open(database.BackendPebble, dir, enc, testCache(t))
	if err != nil {
		t.Fatalf("reopen(encrypted): %v", err)
	}
	defer func() { _ = reopened.Close() }()
	mustGet(t, reopened, "secret", secret)
}

func TestPebbleConfig_SizesAHomeStoreAndSharesTheCache(t *testing.T) {
	cache := testCache(t)
	cfg := homestore.PebbleConfig("/x/pebble", nil, cache)
	if cfg.MemTableSize != localengine.HomeMemTableSize {
		t.Errorf("MemTableSize = %d, want %d", cfg.MemTableSize, localengine.HomeMemTableSize)
	}
	if cfg.MemTableStopWritesThreshold != 2 {
		t.Errorf("MemTableStopWritesThreshold = %d, want 2", cfg.MemTableStopWritesThreshold)
	}
	if cfg.MaxOpenFiles != localengine.HomeMaxOpenFiles {
		t.Errorf("MaxOpenFiles = %d, want %d", cfg.MaxOpenFiles, localengine.HomeMaxOpenFiles)
	}
	if cfg.MaxConcurrentCompactions != 1 {
		t.Errorf("MaxConcurrentCompactions = %d, want 1", cfg.MaxConcurrentCompactions)
	}
	if cfg.Cache != cache {
		t.Error("Cache is not the node's shared cache")
	}
	if cfg.WALDir != "" {
		t.Errorf("WALDir = %q, want the store's own directory", cfg.WALDir)
	}
	if cfg.FS != nil {
		t.Error("FS set without an enabled Encryptor")
	}
	if enc := homestore.PebbleConfig("/x/pebble", testEncryptor(t), cache); enc.FS == nil {
		t.Error("FS not wrapped with an enabled Encryptor")
	}
}
