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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// followFaultCatalog is a Catalog whose List fails with listErr when it is
// set, and whose ListTenant fails with listTenantErr[tenant] when that is
// set.
type followFaultCatalog struct {
	Catalog
	listErr       error
	listTenantErr map[string]error
}

var _ Catalog = (*followFaultCatalog)(nil)

func (c *followFaultCatalog) List(ctx context.Context) ([]DatabaseMeta, error) {
	if c.listErr != nil {
		return nil, c.listErr
	}
	return c.Catalog.List(ctx)
}

func (c *followFaultCatalog) ListTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	if err := c.listTenantErr[tenantID]; err != nil {
		return nil, err
	}
	return c.Catalog.ListTenant(ctx, tenantID)
}

// newFollowFaultManager returns a Manager over a fresh in-memory catalog
// wrapped in a followFaultCatalog.
func newFollowFaultManager(t *testing.T) (*Manager, *followFaultCatalog) {
	t.Helper()
	inner, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	cat := &followFaultCatalog{Catalog: inner, listTenantErr: map[string]error{}}
	m := NewManager(nil, t.TempDir())
	m.SetCatalog(cat)
	t.Cleanup(func() { _ = m.Close() })
	return m, cat
}

// stallTenantCatalog is a Catalog whose ListTenant for stall waits until its
// context ends, and which records, for every other tenant, whether the
// context ListTenant got was still live.
type stallTenantCatalog struct {
	Catalog
	stall string
	mu    sync.Mutex
	live  map[string]bool
}

func (c *stallTenantCatalog) ListTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	if tenantID == c.stall {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	c.mu.Lock()
	c.live[tenantID] = ctx.Err() == nil
	c.mu.Unlock()
	return c.Catalog.ListTenant(ctx, tenantID)
}

// TestFollowCatalog_EachTenantOnItsOwnTimeout checks that a tenant whose
// follow runs out its time does not use up the time of the others: every
// other tenant of the pass is followed on a live context, and the stalled
// tenant's timeout is returned for the watch to retry.
func TestFollowCatalog_EachTenantOnItsOwnTimeout(t *testing.T) {
	m, inner := newFollowFaultManager(t)
	cat := &stallTenantCatalog{Catalog: inner.Catalog, stall: "stalled", live: map[string]bool{}}
	m.SetCatalog(cat)
	m.followTimeout = 100 * time.Millisecond
	if got := (&Manager{}).followTimeoutOrDefault(); got != catalogTimeout {
		t.Errorf("unset follow timeout = %v, want catalogTimeout", got)
	}
	ctx := context.Background()
	for _, tenantID := range []string{"stalled", "acme", "vault", "zeta"} {
		if err := cat.Create(ctx, DatabaseMeta{TenantID: tenantID, Name: "db"}); err != nil {
			t.Fatalf("Create %s: %v", tenantID, err)
		}
	}
	// Every other tenant's follow takes 60ms of its 100ms: three of them, or
	// any one after the stalled tenant, would run out a pass-wide clock.
	cat.Catalog = &delayTenantCatalog{Catalog: inner.Catalog, delay: 60 * time.Millisecond}

	err := m.FollowCatalog(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("FollowCatalog = %v, want the stalled tenant's deadline joined", err)
	}
	cat.mu.Lock()
	defer cat.mu.Unlock()
	for _, tenantID := range []string{"acme", "vault", "zeta"} {
		if live, ok := cat.live[tenantID]; !ok || !live {
			t.Errorf("tenant %s followed = %v on a live context = %v, want both", tenantID, ok, live)
		}
	}
}

// delayTenantCatalog is a Catalog whose ListTenant waits delay first.
type delayTenantCatalog struct {
	Catalog
	delay time.Duration
}

func (c *delayTenantCatalog) ListTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	time.Sleep(c.delay)
	return c.Catalog.ListTenant(ctx, tenantID)
}

// hookJoiningManager is newJoiningManager with its catalog wrapped in a
// hookCatalog, returned with the catalog it wraps.
func hookJoiningManager(t *testing.T) (*Manager, DatabaseConfig, *hookCatalog) {
	t.Helper()
	m, cfg := newJoiningManager(t)
	inner, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	cat := &hookCatalog{Catalog: inner}
	m.SetCatalog(cat)
	return m, cfg, cat
}

func TestFollowCatalogRecord_NoCatalog(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	var required *CatalogRequiredError
	if err := m.FollowCatalogRecord(context.Background(), "tenant-a", "orders"); !errors.As(err, &required) {
		t.Fatalf("FollowCatalogRecord = %v, want *CatalogRequiredError", err)
	}
}

func TestFollowCatalogRecord_GetFails(t *testing.T) {
	m, cfg, cat := hookJoiningManager(t)
	cat.getErr = catalogGetFailedError{}
	if err := m.FollowCatalogRecord(context.Background(), cfg.TenantID, cfg.Name); !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalogRecord = %v, want the catalog read failure", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); ok {
		t.Fatal("a follow whose read failed opened the database")
	}
}

func TestFollowCatalogRecord_NameNotRecorded(t *testing.T) {
	m, cfg := newJoiningManager(t)
	if err := m.FollowCatalogRecord(context.Background(), cfg.TenantID, "absent"); err != nil {
		t.Fatalf("FollowCatalogRecord of an unrecorded name = %v, want nil", err)
	}
	if _, ok := m.Local("absent", cfg.TenantID); ok {
		t.Fatal("an unrecorded name was opened")
	}
}

func TestFollowCatalogRecord_HeldLocallyAndCurrentKeepsIt(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("first FollowCatalogRecord = %v", err)
	}
	db, ok := m.Local(cfg.Name, cfg.TenantID)
	if !ok {
		t.Fatal("the follow did not open the database")
	}
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("second FollowCatalogRecord = %v", err)
	}
	if again, ok := m.Local(cfg.Name, cfg.TenantID); !ok || again != db {
		t.Fatalf("Local after a follow of a current record = (%p, %v), want %p", again, ok, db)
	}
}

func TestFollowCatalogRecord_ReleasesARecordGone(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("FollowCatalogRecord = %v", err)
	}
	db, ok := m.Local(cfg.Name, cfg.TenantID)
	if !ok {
		t.Fatal("the follow did not open the database")
	}
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	if err := cat.Delete(ctx, cfg.TenantID, cfg.Name, db.Incarnation(), ""); err != nil {
		t.Fatalf("catalog Delete: %v", err)
	}
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("FollowCatalogRecord of a deleted record = %v, want nil", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); ok {
		t.Fatal("a database whose record is gone was kept")
	}
}

func TestFollowCatalogRecord_ReleaseRefusedIsReturned(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("FollowCatalogRecord = %v", err)
	}
	db, ok := m.Local(cfg.Name, cfg.TenantID)
	if !ok {
		t.Fatal("the follow did not open the database")
	}
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	if err := cat.Delete(ctx, cfg.TenantID, cfg.Name, db.Incarnation(), ""); err != nil {
		t.Fatalf("catalog Delete: %v", err)
	}
	// Another operation holds the name: the release cannot take it.
	unclaim, claimed := m.tryClaim(keyFor(cfg.TenantID, cfg.Name))
	if !claimed {
		t.Fatal("claim refused")
	}
	defer unclaim()
	var stale *StaleDatabaseError
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); !errors.As(err, &stale) {
		t.Fatalf("FollowCatalogRecord = %v, want *StaleDatabaseError", err)
	}
	if _, ok := m.databases.Load(keyFor(cfg.TenantID, cfg.Name)); !ok {
		t.Fatal("entry released although its claim was held")
	}
}

func TestFollowCatalogRecord_OwnedByAnotherNodeIsNotOpened(t *testing.T) {
	m, cfg := newJoiningManager(t)
	ctx := context.Background()
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	meta := catalogRecord(t, m, cfg.TenantID, cfg.Name)
	if err := cat.Update(ctx, cfg.TenantID, cfg.Name, meta.Incarnation, func(r *DatabaseMeta) error {
		r.OwnerNode = "node-elsewhere"
		return nil
	}); err != nil {
		t.Fatalf("catalog Update: %v", err)
	}
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("FollowCatalogRecord of a record another node owns = %v, want nil", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); ok {
		t.Fatal("a database another node owns was opened here")
	}
}

func TestFollowCatalogRecord_RecordGoneBeforeOpen(t *testing.T) {
	m, cfg, cat := hookJoiningManager(t)
	ctx := context.Background()
	meta := catalogRecord(t, m, cfg.TenantID, cfg.Name)
	// The record goes between the follow's read and its open's re-read.
	cat.afterGet = func() {
		if err := cat.Catalog.Delete(ctx, cfg.TenantID, cfg.Name, meta.Incarnation, ""); err != nil {
			t.Errorf("catalog Delete: %v", err)
		}
	}
	if err := m.FollowCatalogRecord(ctx, cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("FollowCatalogRecord = %v, want nil", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); ok {
		t.Fatal("a record gone before its open was opened")
	}
}

func TestFollowCatalogRecord_OpenErrorIsReturned(t *testing.T) {
	m, cfg, cat := hookJoiningManager(t)
	// The follow's read succeeds; the open's re-read fails.
	cat.afterGet = func() { cat.getErr = catalogGetFailedError{} }
	if err := m.FollowCatalogRecord(context.Background(), cfg.TenantID, cfg.Name); !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalogRecord = %v, want the open's read failure", err)
	}
}

func TestFollowCatalogRecord_NameHeldPastTheWaitIsLeft(t *testing.T) {
	m, cfg := newJoiningManager(t)
	key := keyFor(cfg.TenantID, cfg.Name)
	// A claim the wait cannot follow: it gives up at once, as at its
	// timeout, with *AlreadyExistsError.
	m.inFlight.Store(key, "not a claim channel")
	defer m.inFlight.Delete(key)
	if err := m.FollowCatalogRecord(context.Background(), cfg.TenantID, cfg.Name); err != nil {
		t.Fatalf("FollowCatalogRecord = %v, want nil", err)
	}
	if _, ok := m.Local(cfg.Name, cfg.TenantID); ok {
		t.Fatal("a name another operation holds was opened")
	}
}

func TestFollowCatalog_NoCatalog(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	var required *CatalogRequiredError
	if err := m.FollowCatalog(context.Background()); !errors.As(err, &required) {
		t.Fatalf("FollowCatalog = %v, want *CatalogRequiredError", err)
	}
}

func TestFollowCatalog_ListFails(t *testing.T) {
	m, cat := newFollowFaultManager(t)
	cat.listErr = catalogGetFailedError{}
	if err := m.FollowCatalog(context.Background()); !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalog = %v, want the list failure", err)
	}
}

func TestFollowCatalog_FollowsTenantsHeldButNotListed(t *testing.T) {
	m, cat := newFollowFaultManager(t)
	ctx := context.Background()
	kept, err := m.CreateForTenant(tenantContext("tenant-a"), validMemoryConfig("orders"))
	if err != nil {
		t.Fatalf("CreateForTenant tenant-a: %v", err)
	}
	gone, err := m.CreateForTenant(tenantContext("tenant-b"), validMemoryConfig("orders"))
	if err != nil {
		t.Fatalf("CreateForTenant tenant-b: %v", err)
	}
	// tenant-b's only record goes behind the manager's back: the catalog
	// lists no database of it, and only the open map names the tenant.
	if err := cat.Catalog.Delete(ctx, "tenant-b", "orders", gone.Incarnation(), ""); err != nil {
		t.Fatalf("catalog Delete: %v", err)
	}
	if err := m.FollowCatalog(ctx); err != nil {
		t.Fatalf("FollowCatalog = %v", err)
	}
	if _, ok := m.databases.Load(keyFor("tenant-b", "orders")); ok {
		t.Fatal("a database of a tenant the catalog no longer lists was kept")
	}
	if got, ok := m.databases.Load(keyFor("tenant-a", "orders")); !ok || got != kept {
		t.Fatal("a listed tenant's database was not kept")
	}
}

func TestFollowCatalog_JoinsTenantErrors(t *testing.T) {
	m, cat := newFollowFaultManager(t)
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		if _, err := m.CreateForTenant(tenantContext(tenant), validMemoryConfig("orders")); err != nil {
			t.Fatalf("CreateForTenant %s: %v", tenant, err)
		}
	}
	errA := errors.New("tenant-a list failed")
	errB := errors.New("tenant-b list failed")
	cat.listTenantErr["tenant-a"] = errA
	cat.listTenantErr["tenant-b"] = errB
	err := m.FollowCatalog(context.Background())
	if !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Fatalf("FollowCatalog = %v, want both tenants' failures", err)
	}
}

func TestListForTenant_ListTenantFails(t *testing.T) {
	m, cat := newFollowFaultManager(t)
	errA := errors.New("tenant-a list failed")
	cat.listTenantErr["tenant-a"] = errA
	if _, err := m.ListForTenant(tenantContext("tenant-a")); !errors.Is(err, errA) {
		t.Fatalf("ListForTenant = %v, want the list failure", err)
	}
}

func TestAwaitOpenClaim_ProceedsWhenTheClaimIsReleased(t *testing.T) {
	m, cfg := newJoiningManager(t)
	key := keyFor(cfg.TenantID, cfg.Name)
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		t.Fatal("claim refused")
	}
	type result struct {
		unclaim func()
		err     error
	}
	done := make(chan result, 1)
	go func() {
		u, err := m.awaitOpenClaim(context.Background(), key)
		done <- result{u, err}
	}()
	select {
	case r := <-done:
		t.Fatalf("awaitOpenClaim returned (%v) while the claim was held", r.err)
	case <-time.After(20 * time.Millisecond):
	}
	unclaim()
	r := <-done
	if r.err != nil {
		t.Fatalf("awaitOpenClaim = %v, want the claim", r.err)
	}
	if _, held := m.tryClaim(key); held {
		t.Fatal("awaitOpenClaim returned without holding the claim")
	}
	r.unclaim()
	again, ok := m.tryClaim(key)
	if !ok {
		t.Fatal("the claim awaitOpenClaim returned was not given back")
	}
	again()
}

func TestAwaitOpenClaim_CancelledContext(t *testing.T) {
	m, cfg := newJoiningManager(t)
	key := keyFor(cfg.TenantID, cfg.Name)
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		t.Fatal("claim refused")
	}
	defer unclaim()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.awaitOpenClaim(ctx, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("awaitOpenClaim = %v, want context.Canceled", err)
	}
}

func TestAwaitOpenClaim_UnfollowableClaimRefuses(t *testing.T) {
	m, cfg := newJoiningManager(t)
	key := keyFor(cfg.TenantID, cfg.Name)
	m.inFlight.Store(key, "not a claim channel")
	defer m.inFlight.Delete(key)
	var exists *AlreadyExistsError
	if _, err := m.awaitOpenClaim(context.Background(), key); !errors.As(err, &exists) {
		t.Fatalf("awaitOpenClaim = %v, want *AlreadyExistsError", err)
	}
}
