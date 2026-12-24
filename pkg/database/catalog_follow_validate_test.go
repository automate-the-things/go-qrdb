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

package database

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// cat0 returns m's catalog.
func cat0(t *testing.T, m *Manager) Catalog {
	t.Helper()
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	return cat
}

// putRawCatalogRecord writes meta under the catalog key of (tenantID, name)
// straight into m's system store, as a record no Manager would write.
func putRawCatalogRecord(t *testing.T, m *Manager, tenantID, name string, meta DatabaseMeta) {
	t.Helper()
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	kvc, ok := cat.(*KVCatalog)
	if !ok {
		t.Fatalf("catalog is %T, want *KVCatalog", cat)
	}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := kvc.system.Put(context.Background(), CatalogKey(tenantID, name), data); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

// TestFollowCatalog_RefusesARecordNamingNoValidDatabase: a catalog record
// keyed "../x", or whose content names another database than its key, is
// refused by the record follow and by the pass: nothing is opened, and no
// directory is created or removed.
func TestFollowCatalog_RefusesARecordNamingNoValidDatabase(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	meta := catalogRecord(t, m, cfg.TenantID, cfg.Name)

	// A directory the traversal would reach: the manager's parent's "x".
	victim := filepath.Join(filepath.Dir(m.dbDir(cfg.TenantID, "probe")), "..", "x")
	if err := os.MkdirAll(victim, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	traversal := meta
	traversal.Name = "../x"
	putRawCatalogRecord(t, m, cfg.TenantID, "../x", traversal)

	mismatched := meta
	mismatched.Name = "other"
	putRawCatalogRecord(t, m, cfg.TenantID, "elsewhere", mismatched)

	var invalid *InvalidCatalogRecordError
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, "../x"); !errors.As(err, &invalid) {
		t.Fatalf("FollowCatalogRecord(../x) = %v, want *InvalidCatalogRecordError", err)
	}
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, "elsewhere"); !errors.As(err, &invalid) {
		t.Fatalf("FollowCatalogRecord(elsewhere) = %v, want *InvalidCatalogRecordError", err)
	}
	if err := m.FollowCatalogRecord(ctx, "..", cfg.Name); !errors.As(err, &invalid) {
		t.Fatalf("FollowCatalogRecord(tenant ..) = %v, want *InvalidCatalogRecordError", err)
	}
	for _, name := range []string{"../x", "elsewhere", "other"} {
		if _, ok := m.Local(name, cfg.TenantID); ok {
			t.Fatalf("the record follow opened %q", name)
		}
	}

	// The pass refuses the traversal record and opens the valid one. (A pass
	// reads records without their keys: the mismatch is the record follow's
	// to refuse, and the record is removed first.)
	kvc, _ := cat0(t, m).(*KVCatalog)
	if err := kvc.system.Delete(ctx, CatalogKey(cfg.TenantID, "elsewhere")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := m.FollowCatalog(ctx); !errors.As(err, &invalid) {
		t.Fatalf("FollowCatalog = %v, want *InvalidCatalogRecordError joined", err)
	}
	if _, ok := m.Local("../x", cfg.TenantID); ok {
		t.Fatal("the pass opened ../x")
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); !ok {
		t.Fatal("the pass did not open the valid record")
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("directory outside the data dir: %v, want it untouched", err)
	}
}

// TestFollowCatalog_RefusedRecordReleasesNothing checks that a pass which
// refuses the record of a database this node holds leaves the database open:
// a refused record opens nothing and releases nothing, so the pass does not
// take it for the record having gone.
func TestFollowCatalog_RefusedRecordReleasesNothing(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	meta := catalogRecord(t, m, cfg.TenantID, cfg.Name)
	if err := m.FollowCatalog(ctx); err != nil {
		t.Fatalf("FollowCatalog: %v", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); !ok {
		t.Fatal("the pass did not open the valid record")
	}

	forged := meta
	forged.TenantID = cfg.TenantID + "-forged"
	putRawCatalogRecord(t, m, cfg.TenantID, cfg.Name, forged)

	var invalid *InvalidCatalogRecordError
	if err := m.FollowCatalog(ctx); !errors.As(err, &invalid) {
		t.Fatalf("FollowCatalog = %v, want *InvalidCatalogRecordError joined", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); !ok {
		t.Fatal("the pass released the database whose record it refused")
	}
}

// TestFollowCatalogRecord_ReconcilesTheDatabaseAnotherOpenerStored: an open
// that held the name with the record's old, etcd-disabled content stores its
// database while the follow of the enabling change waits on its claim; the
// follow reconciles that database with the record it read, so the observer
// sees etcd enabled.
func TestFollowCatalogRecord_ReconcilesTheDatabaseAnotherOpenerStored(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	key := keyFor(cfg.TenantID, cfg.Name)
	old := catalogRecord(t, m, cfg.TenantID, cfg.Name)

	var mu sync.Mutex
	var seen []*EtcdConfig
	m.SetEtcdObserver(func(_, _ string, c *EtcdConfig) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, c)
		return nil
	})

	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		t.Fatal("claim on a fresh manager refused")
	}
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	if err := cat.Update(ctx, cfg.TenantID, cfg.Name, old.Incarnation, func(r *DatabaseMeta) error {
		r.Protocol.Etcd = &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:0"}
		return nil
	}); err != nil {
		t.Fatalf("catalog Update: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name) }()
	time.Sleep(50 * time.Millisecond)
	// The opener read the record before the update and stores its database.
	if _, err := m.openMeta(key, old); err != nil {
		unclaim()
		t.Fatalf("openMeta: %v", err)
	}
	unclaim()
	if err := <-done; err != nil {
		t.Fatalf("FollowCatalogRecord = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 || seen[len(seen)-1] == nil || !seen[len(seen)-1].Enabled {
		t.Fatalf("observer saw %v, want etcd enabled last", seen)
	}
}

// TestFollowCatalog_ReturnsARecordThatDidNotOpen: a pass in which one
// record's open fails returns that failure, so the catalog watch retries the
// pass, instead of reporting success.
func TestFollowCatalog_ReturnsARecordThatDidNotOpen(t *testing.T) {
	m, cfg, cat := hookJoiningManager(t)
	cat.getErr = catalogGetFailedError{}
	if err := m.FollowCatalog(context.Background()); !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalog = %v, want the open's read failure", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); ok {
		t.Fatal("a record whose open failed is open")
	}
}
