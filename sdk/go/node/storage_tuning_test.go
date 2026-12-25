// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// TestCreateNodeStorage_PebbleTakesTheStorageTuning pins that the storage
// section's cache_size, wal_dir and max_open_files reach Pebble on the node
// path: its OPTIONS file records them and the WAL is in wal_dir.
func TestCreateNodeStorage_PebbleTakesTheStorageTuning(t *testing.T) {
	dataDir := t.TempDir()
	walDir := filepath.Join(t.TempDir(), "wal")
	cfg := qrdbconfig.StorageConfig{CacheSize: 16 << 20, WALDir: walDir, MaxOpenFiles: 222}

	stg, _, err := createNodeStorage(nil, database.BackendPebble, dataDir, nil, cfg)
	if err != nil {
		t.Fatalf("createNodeStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	assertPebbleTuning(t, filepath.Join(dataDir, "pebble"), walDir,
		"cache_size=16777216", "max_open_files=222", "wal_dir="+walDir)
}

// TestCreateNodeStorage_FallbackToPebbleKeepsTheTuning pins that a backend
// type createNodeStorage does not name falls back to Pebble with the same
// tuning, so wal_dir is honoured whatever the database's backend says.
func TestCreateNodeStorage_FallbackToPebbleKeepsTheTuning(t *testing.T) {
	dataDir := t.TempDir()
	walDir := filepath.Join(t.TempDir(), "wal")

	stg, _, err := createNodeStorage(nil, "", dataDir, nil, qrdbconfig.StorageConfig{WALDir: walDir})
	if err != nil {
		t.Fatalf("createNodeStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	assertPebbleTuning(t, filepath.Join(dataDir, "pebble"), walDir, "wal_dir="+walDir)
}

// unsealedStandaloneConfig is a seal-disabled standalone config on dataDir
// whose storage.backend is backend, with no network listeners.
func unsealedStandaloneConfig(dataDir, backend string) *qrdbconfig.Config {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = dataDir
	cfg.Storage.Backend = backend
	cfg.Seal.Enabled = false
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	return cfg
}

// writeFileNodeStore leaves a file-backend node store holding one key in
// dataDir, the way a node configured with storage.backend "file" does.
func writeFileNodeStore(t *testing.T, dataDir string) {
	t.Helper()
	stg, err := lifecycle.NewLocalStorage(database.BackendFile, dataDir, nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage(file): %v", err)
	}
	if err := stg.Set([]byte("s1-key"), []byte("s1-value")); err != nil {
		_ = stg.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNewStandaloneNode_UnrecognisedBackend_RefusesOtherBackendStore pins
// S1 on the fallback: a storage.backend the node store does not name opens
// Pebble, so over a file store it is refused as Pebble before
// <dataDir>/pebble is created, and over an empty directory it opens Pebble.
func TestNewStandaloneNode_UnrecognisedBackend_RefusesOtherBackendStore(t *testing.T) {
	const unrecognised = "lsm-of-the-future"

	dataDir := t.TempDir()
	writeFileNodeStore(t, dataDir)
	n, err := NewStandaloneNode(context.Background(), unsealedStandaloneConfig(dataDir, unrecognised), nil)
	if n != nil {
		_ = n.Close()
	}
	var mm *lifecycle.StoreBackendMismatchError
	if !errors.As(err, &mm) {
		t.Fatalf("err = %v (%T), want *lifecycle.StoreBackendMismatchError", err, err)
	}
	if mm.DataDir != dataDir || mm.Found != database.BackendFile || mm.Configured != database.BackendPebble {
		t.Fatalf("mismatch = %+v, want {DataDir:%s Found:file Configured:pebble}", mm, dataDir)
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, "pebble")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("pebble root after the refusal: stat err = %v, want not exist", statErr)
	}

	empty := t.TempDir()
	n, err = NewStandaloneNode(context.Background(), unsealedStandaloneConfig(empty, unrecognised), nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode on an empty directory: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if _, err := os.Stat(filepath.Join(empty, "pebble")); err != nil {
		t.Fatalf("pebble root on an empty directory: %v", err)
	}
}

// assertPebbleTuning fails t unless the Pebble store in pebbleDir recorded
// every option in want and keeps its write-ahead log in walDir alone.
func assertPebbleTuning(t *testing.T, pebbleDir, walDir string, want ...string) {
	t.Helper()
	opts, err := filepath.Glob(filepath.Join(pebbleDir, "OPTIONS-*"))
	if err != nil || len(opts) == 0 {
		t.Fatalf("no pebble OPTIONS file in %s (err %v)", pebbleDir, err)
	}
	data, err := os.ReadFile(opts[len(opts)-1])
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	for _, w := range want {
		if !strings.Contains(string(data), w) {
			t.Errorf("pebble OPTIONS lacks %q", w)
		}
	}
	if wal, _ := filepath.Glob(filepath.Join(walDir, "*.log")); len(wal) == 0 {
		t.Errorf("no WAL file in wal_dir %s", walDir)
	}
	if wal, _ := filepath.Glob(filepath.Join(pebbleDir, "*.log")); len(wal) != 0 {
		t.Errorf("WAL files %v under the data directory, want them only in wal_dir", wal)
	}
}
