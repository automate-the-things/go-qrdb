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

package middleware

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// tombstonedTenants answers ErrTenantNotFound for every id, the way a
// tenant service answers for a deleted tenant, and reports the ids in
// deleted as tombstoned.
type tombstonedTenants struct {
	deleted map[string]bool
	tombErr error
	checks  int
}

func (r *tombstonedTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, tenant.ErrTenantNotFound
}

func (r *tombstonedTenants) TenantTombstoned(_ context.Context, id string) (bool, error) {
	r.checks++
	return r.deleted[id], r.tombErr
}

func wantDeleted(t *testing.T, op string, err error) {
	t.Helper()
	var na *TenantNotActiveError
	if !errors.As(err, &na) || na.Status != TenantStatusDeleted {
		t.Fatalf("%s = %v; want *TenantNotActiveError with status %q", op, err, TenantStatusDeleted)
	}
}

// A tenant with a deletion tombstone is refused by the gate itself; only a
// never-registered id keeps today's admission.
func TestTenantStatus_TombstonedTenantRefusedByAdmitTenant(t *testing.T) {
	r := &tombstonedTenants{deleted: map[string]bool{"acme": true}}
	for name, reader := range map[string]TenantStatusReader{
		"uncached": r,
		"cached":   NewTenantStatusCache(r, TenantStatusTTL),
	} {
		t.Run(name, func(t *testing.T) {
			m := newTestMiddleware(&mockAuthorizer{}, WithTenantStatusReader(reader))
			wantDeleted(t, "AdmitTenant(acme)", m.AdmitTenant(context.Background(), "acme"))
			if err := m.AdmitTenant(context.Background(), "never-registered"); err != nil {
				t.Fatalf("AdmitTenant(never-registered) = %v; want admitted", err)
			}
		})
	}
}

// A tombstone that cannot be read fails closed.
func TestTenantStatus_TombstoneReadErrorFailsClosed(t *testing.T) {
	r := &tombstonedTenants{tombErr: errors.New("io")}
	m := newTestMiddleware(&mockAuthorizer{}, WithTenantStatusReader(NewTenantStatusCache(r, TenantStatusTTL)))
	var su *TenantStatusUnavailableError
	if err := m.AdmitTenant(context.Background(), "acme"); !errors.As(err, &su) {
		t.Fatalf("AdmitTenant = %v; want *TenantStatusUnavailableError", err)
	}
}

// An identity authenticated before the delete is refused on its next
// operation, with no wait for the status cache: the teardown invalidates it.
func TestTenantStatus_DeletedTenantRefusesAuthenticatedIdentity(t *testing.T) {
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	ctx := context.Background()
	if _, err := svc.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	cache := NewTenantStatusCache(svc, time.Hour)
	m := newTestMiddleware(&mockAuthorizer{}, WithAuthenticator(tokenAuthenticator{
		"Bearer acme-tok": {Subject: "bob", TenantID: "acme"},
	}), WithTenantStatusReader(cache))
	actx, id, err := m.Authenticate(auth.WithHTTPAuthorization(ctx, "Bearer acme-tok"))
	if err != nil {
		t.Fatalf("Authenticate while active: %v", err)
	}
	if err := m.AuthorizeTenant(actx, "acme", permission.KVGet); err != nil {
		t.Fatalf("AuthorizeTenant while active: %v", err)
	}

	if err := svc.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	cache.(TenantStatusInvalidator).Invalidate("acme")

	wantDeleted(t, "AuthorizeTenant", m.AuthorizeTenant(actx, "acme", permission.KVGet))
	wantDeleted(t, "AdmitIdentity", m.AdmitIdentity(ctx, id))
	if _, _, err := m.Authenticate(auth.WithHTTPAuthorization(ctx, "Bearer acme-tok")); err == nil {
		t.Fatal("Authenticate after delete succeeded; want refused")
	}
}

// An Invalidate that lands while a read is in flight voids what that read
// would cache.
func TestTenantStatusCache_InvalidateDuringReadNotCached(t *testing.T) {
	r := &invalidatingReader{}
	c := newTenantStatusCache(r, time.Hour, time.Now, TenantStatusCacheMaxEntries)
	r.during = func() { c.Invalidate("acme") }
	if _, err := c.GetTenant(context.Background(), "acme"); err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	r.during = nil
	if _, err := c.GetTenant(context.Background(), "acme"); err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if r.calls != 2 {
		t.Fatalf("reads = %d; want 2 (the first answer was invalidated in flight)", r.calls)
	}
}

type invalidatingReader struct {
	calls  int
	during func()
}

func (r *invalidatingReader) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	r.calls++
	if r.during != nil {
		r.during()
	}
	return &tenant.TenantInfo{ID: id, Status: tenant.StatusActive}, nil
}
