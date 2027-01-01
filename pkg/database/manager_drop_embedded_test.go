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

package database

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// TestEmbeddedBackendFactory_RecordRoot pins the root the default factory
// names for a record: its explicit DataDir on a persistent backend, and none
// for a default directory or a store with no directory of its own.
func TestEmbeddedBackendFactory_RecordRoot(t *testing.T) {
	f := NewEmbeddedBackendFactory()
	dir := filepath.Join(t.TempDir(), "app-data")
	for _, tc := range []struct {
		name string
		cfg  DatabaseConfig
		want string
	}{
		{"pebble explicit", DatabaseConfig{Name: "a", Backend: BackendPebble, DataDir: dir}, dir},
		{"file explicit", DatabaseConfig{Name: "a", Backend: BackendFile, DataDir: dir}, dir},
		{"objstore explicit", DatabaseConfig{Name: "a", Backend: BackendObjstore, DataDir: dir}, dir},
		{"objstore default dir", DatabaseConfig{Name: "a", Backend: BackendObjstore, DataDir: dir, DataDirDefault: true}, ""},
		{"pebble default dir", DatabaseConfig{Name: "a", Backend: BackendPebble, DataDir: dir, DataDirDefault: true}, ""},
		{"pebble no dir", DatabaseConfig{Name: "a", Backend: BackendPebble}, ""},
		{"memory", DatabaseConfig{Name: "a", Backend: BackendMemory, DataDir: dir}, ""},
	} {
		got, err := f.RecordRoot(tc.cfg)
		if err != nil || got != tc.want {
			t.Errorf("%s: RecordRoot = %q, %v; want %q", tc.name, got, err, tc.want)
		}
	}
}

// TestManager_DefaultFactoryDropRemovesExplicitDataDir proves the explicit
// root cleanup (go-qrdb#923 review round 2) through the default embedded
// factory, not a test factory: a drop removes the explicit data directory
// the create made, and the name recreates on that directory empty.
func TestManager_DefaultFactoryDropRemovesExplicitDataDir(t *testing.T) {
	ctx := context.Background()
	for _, backend := range []BackendType{BackendPebble, BackendFile} {
		t.Run(string(backend), func(t *testing.T) {
			m := newCatalogManager(slog.Default(), t.TempDir())
			t.Cleanup(func() { _ = m.Close() })
			if _, ok := m.factory.(*EmbeddedBackendFactory); !ok {
				t.Fatalf("manager factory = %T, want the default *EmbeddedBackendFactory", m.factory)
			}
			dir := filepath.Join(t.TempDir(), "app-data")
			cfg := DatabaseConfig{Name: "app", Backend: backend, DataDir: dir}
			db, err := m.Create(cfg)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := db.Backend().Put(ctx, []byte("k"), []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := m.Drop(ctx, "app"); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("explicit data dir after the drop: stat err = %v, want it removed", err)
			}
			again, err := m.Create(cfg)
			if err != nil {
				t.Fatalf("Create again on the dropped data dir: %v", err)
			}
			if v, err := again.Backend().Get(ctx, []byte("k")); err != nil || v != nil {
				t.Fatalf("recreated database Get(k) = %q, %v; want empty", v, err)
			}
		})
	}
}
