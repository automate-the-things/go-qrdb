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

package lifecycle

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestNodeVolumePools_EmptyConfigAddsNodePool: with no storage.volume_pools
// the node serves the built-in pool "node" (provider "dir") at
// <data_dir>/tenants, created with mode 0700, and the "dir" provider opens it.
func TestNodeVolumePools_EmptyConfigAddsNodePool(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")

	pools, err := NodeVolumePools(dataDir, nil)
	if err != nil {
		t.Fatalf("NodeVolumePools: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("pools = %+v, want exactly the built-in pool", pools)
	}
	p := pools[0]
	want, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		t.Fatalf("EvalSymlinks(%s): %v", dataDir, err)
	}
	want = filepath.Join(want, NodePoolDir)
	if p.Name != NodePoolName || p.Provider != "dir" || p.Path != want {
		t.Fatalf("pool = %+v, want {Name:%q Provider:dir Path:%q}", p, NodePoolName, want)
	}
	info, err := os.Stat(p.Path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", p.Path, err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("%s: dir=%v mode=%v, want a 0700 directory", p.Path, info.IsDir(), info.Mode().Perm())
	}

	// A second boot finds the directory and returns the same pool.
	again, err := NodeVolumePools(dataDir, nil)
	if err != nil || len(again) != 1 || again[0].Name != p.Name || again[0].Provider != p.Provider || again[0].Path != p.Path {
		t.Fatalf("second NodeVolumePools = %+v, %v; want %+v", again, err, p)
	}

	registry, err := NewVolumeRegistry()
	if err != nil {
		t.Fatalf("NewVolumeRegistry: %v", err)
	}
	open, rows := OpenConfiguredVolumes(context.Background(), "node-1", pools, registry, slog.Default())
	t.Cleanup(func() { CloseOpenedVolumes(context.Background(), rows, slog.Default()) })
	if failed := FailedOpens(rows); len(failed) != 0 {
		t.Fatalf("built-in pool failed to open: %+v", failed)
	}
	root, err := open.Root(context.Background(), NodePoolName)
	if err != nil || root != want {
		t.Fatalf("Root(%s) = %q, %v; want %q", NodePoolName, root, err, want)
	}
}

// TestNodeVolumePools_ConfiguredPoolsUnchanged: configured pools are served
// as configured; no built-in pool is added and no <data_dir>/tenants made.
func TestNodeVolumePools_ConfiguredPoolsUnchanged(t *testing.T) {
	dataDir := t.TempDir()
	configured := []qrdbconfig.VolumePoolConfig{
		{Name: "fast", Path: filepath.Join(t.TempDir(), "fast")},
		{Name: "bulk", Provider: "dir", Path: filepath.Join(t.TempDir(), "bulk")},
	}

	pools, err := NodeVolumePools(dataDir, configured)
	if err != nil {
		t.Fatalf("NodeVolumePools: %v", err)
	}
	if len(pools) != len(configured) {
		t.Fatalf("pools = %+v, want %+v", pools, configured)
	}
	for i := range configured {
		if pools[i].Name != configured[i].Name || pools[i].Provider != configured[i].Provider || pools[i].Path != configured[i].Path {
			t.Fatalf("pools[%d] = %+v, want %+v", i, pools[i], configured[i])
		}
	}
	if _, err := os.Stat(filepath.Join(dataDir, NodePoolDir)); !os.IsNotExist(err) {
		t.Fatalf("%s/%s exists (err %v): no built-in pool with configured pools", dataDir, NodePoolDir, err)
	}
}

// newNodePoolTestCatalog builds the replicated volume catalog over a real
// local KV engine, as the composition roots build it over their host.
func newNodePoolTestCatalog(t *testing.T) *volume.Catalog {
	t.Helper()
	stg, err := localengine.NewStorage(database.BackendMemory, "", nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage(memory): %v", err)
	}
	host := backend.NewLocalBackend(engine.NewKVEngine(stg))
	t.Cleanup(func() { _ = host.Close() })
	catalogKV := NewVolumeCatalogKVServicer(service.NewKVService(host, shard.ShardKV))
	catalogTx := service.NewTransactionService(host, shard.ShardKV)
	catalog, err := volume.NewCatalog(catalogKV, catalogTx, volume.NewRegistry())
	if err != nil {
		t.Fatalf("volume.NewCatalog: %v", err)
	}
	return catalog
}

// TestEnsureNodePool_Idempotent: the first call records the built-in pool;
// every later call (a restart, another node) keeps the existing record.
func TestEnsureNodePool_Idempotent(t *testing.T) {
	ctx := context.Background()
	catalog := newNodePoolTestCatalog(t)

	if err := EnsureNodePool(ctx, catalog); err != nil {
		t.Fatalf("first EnsureNodePool: %v", err)
	}
	first, err := catalog.GetPool(ctx, NodePoolName)
	if err != nil {
		t.Fatalf("GetPool after first EnsureNodePool: %v", err)
	}
	if first.Provider != "dir" {
		t.Fatalf("recorded provider = %q, want dir", first.Provider)
	}

	// An operator edit of the record survives the next boot's call.
	desc := "operator note"
	if _, err := catalog.UpdatePool(ctx, NodePoolName, volume.UpdatePoolRequest{Description: &desc}); err != nil {
		t.Fatalf("UpdatePool: %v", err)
	}
	if err := EnsureNodePool(ctx, catalog); err != nil {
		t.Fatalf("second EnsureNodePool: %v", err)
	}
	if err := RecordNodePool(ctx, catalog, slog.Default()); err != nil {
		t.Fatalf("RecordNodePool over an existing record: %v", err)
	}
	second, err := catalog.GetPool(ctx, NodePoolName)
	if err != nil {
		t.Fatalf("GetPool after second EnsureNodePool: %v", err)
	}
	if second.Description != desc || !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("record replaced: got description %q created %v, want %q created %v",
			second.Description, second.CreatedAt, desc, first.CreatedAt)
	}
}
