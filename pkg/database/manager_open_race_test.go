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
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// newJoiningManager returns a second node's Manager over first's catalog: a
// node that joins a cluster whose catalog already records the system
// tenant's databases, the way node2 boots in the cluster integration tests.
func newJoiningManager(t *testing.T) (*Manager, DatabaseConfig) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	firstDir := t.TempDir()
	first := newCatalogManager(logger, firstDir)
	cfg := validMemoryConfig("system")
	cfg.TenantID = tenantid.System
	if _, err := first.Provision(context.Background(), cfg); err != nil {
		t.Fatalf("first node Provision: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })
	joining := NewManager(logger, t.TempDir())
	joining.SetCatalog(testCatalogFor(firstDir))
	t.Cleanup(func() { _ = joining.Close() })
	return joining, cfg
}

// TestManager_ProvisionWaitsForAFollowHoldingTheName: boot's Provision of a
// database the catalog watch is opening at that moment waits for that open
// and returns its database, rather than failing boot with "database already
// exists" (go-qrdb#2311).
func TestManager_ProvisionWaitsForAFollowHoldingTheName(t *testing.T) {
	m, cfg := newJoiningManager(t)
	key := keyFor(cfg.TenantID, cfg.Name)
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		t.Fatal("claim on a fresh manager refused")
	}
	type result struct {
		db  *Database
		err error
	}
	done := make(chan result, 1)
	go func() {
		db, err := m.Provision(context.Background(), cfg)
		done <- result{db, err}
	}()
	select {
	case r := <-done:
		t.Fatalf("Provision returned (%v, %v) while another open held the name", r.db, r.err)
	case <-time.After(50 * time.Millisecond):
	}
	unclaim()
	r := <-done
	if r.err != nil {
		t.Fatalf("Provision = %v, want the database", r.err)
	}
	local, ok := m.Local(cfg.Name, cfg.TenantID)
	if !ok || local != r.db {
		t.Fatalf("Local = (%p, %v), want Provision's database %p", local, ok, r.db)
	}
}

// TestManager_FollowWaitsForAnOpenHoldingTheName: the catalog watch's follow
// of a record whose name another open holds waits for it and leaves the
// database open, rather than giving up on it.
func TestManager_FollowWaitsForAnOpenHoldingTheName(t *testing.T) {
	m, cfg := newJoiningManager(t)
	key := keyFor(cfg.TenantID, cfg.Name)
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		t.Fatal("claim on a fresh manager refused")
	}
	done := make(chan error, 1)
	go func() { done <- m.FollowCatalogRecord(context.Background(), cfg.TenantID, cfg.Name) }()
	time.Sleep(20 * time.Millisecond)
	unclaim()
	if err := <-done; err != nil {
		t.Fatalf("FollowCatalogRecord = %v", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); !ok {
		t.Fatal("the follow that waited did not open the database")
	}
}

// TestManager_FollowCatalogRacesBootOpen runs the catalog watch's first pass
// and boot's Provision of the same database at once: both succeed, and the
// node holds one database, the one Provision returned.
func TestManager_FollowCatalogRacesBootOpen(t *testing.T) {
	for i := 0; i < 50; i++ {
		m, cfg := newJoiningManager(t)
		var (
			wg                 sync.WaitGroup
			db                 *Database
			provErr, followErr error
			recordErr          error
		)
		wg.Add(3)
		go func() {
			defer wg.Done()
			db, provErr = m.Provision(context.Background(), cfg)
		}()
		go func() {
			defer wg.Done()
			followErr = m.FollowCatalog(context.Background())
		}()
		go func() {
			defer wg.Done()
			recordErr = m.FollowCatalogRecord(context.Background(), cfg.TenantID, cfg.Name)
		}()
		wg.Wait()
		if err := errors.Join(provErr, followErr, recordErr); err != nil {
			t.Fatalf("iteration %d: Provision %v, FollowCatalog %v, FollowCatalogRecord %v", i, provErr, followErr, recordErr)
		}
		local, ok := m.Local(cfg.Name, cfg.TenantID)
		if !ok || local != db {
			t.Fatalf("iteration %d: Local = (%p, %v), want Provision's database %p", i, local, ok, db)
		}
	}
}
