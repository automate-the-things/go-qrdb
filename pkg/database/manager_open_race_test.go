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

// awaitClaimWaiter returns once another goroutine waits for key's claim, which
// the caller holds. The claim's channel is unbuffered, so a send on it is
// received only by such a waiter; the waiter finds the name still held and
// waits again.
func awaitClaimWaiter(t *testing.T, m *Manager, key dbKey) {
	t.Helper()
	held, ok := m.inFlight.Load(key)
	if !ok {
		t.Fatal("no claim is held on the name")
	}
	claim, ok := held.(chan struct{})
	if !ok {
		t.Fatalf("in-flight claim is %T, want chan struct{}", held)
	}
	select {
	case claim <- struct{}{}:
	case <-time.After(10 * time.Second):
		t.Fatal("nothing waits for the held claim")
	}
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
	// Provision must not return while the name is held: only a period in which
	// nothing happens can show that.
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
	awaitClaimWaiter(t, m, key)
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
