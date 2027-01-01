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

package credentials

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantStoreHomes is a tenant.HomeStoreSource with one guarded memory store
// per tenant, the shape of a tenant's home store.
type tenantStoreHomes struct {
	mu     sync.Mutex
	stores map[string]*kvstoretest.GuardedMemoryStore
	err    error
}

func (h *tenantStoreHomes) EnsureHome(context.Context, string) error { return nil }

func (h *tenantStoreHomes) HomeStore(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if h.err != nil {
		return nil, h.err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.stores[tenantID]
	if !ok {
		st = kvstoretest.NewGuardedMemoryStore()
		h.stores[tenantID] = st
	}
	return st, nil
}

func tenantStoreValue(t *testing.T, buf *secure.Buffer) string {
	t.Helper()
	defer buf.Destroy()
	var s string
	if err := buf.WithBytes(func(b []byte) error {
		s = string(b)
		return nil
	}); err != nil {
		t.Fatalf("WithBytes: %v", err)
	}
	return s
}

// TestTenantStore drives the shared tenant credential-store rule over a real
// barrier registry: the system tenant gets the system store, an unknown or
// sealed tenant is refused, and a tenant reads its own store, never the
// system one.
func TestTenantStore(t *testing.T) {
	ctx := context.Background()
	logger := testLogger()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("sys-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	sysBarrier, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "system/root"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := sysBarrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("sys-pass"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	registry, err := seal.NewBarrierRegistry(logger, sysBarrier)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	for _, id := range []string{"acme", "globex"} {
		ts, err := seal.NewSoftwareStrategy(ctx, []byte(id+"-pass"))
		if err != nil {
			t.Fatalf("NewSoftwareStrategy(%s): %v", id, err)
		}
		tb, err := registry.RegisterTenant(ctx, id, seal.NewMemoryBackend(), seal.BarrierConfig{}, ts)
		if err != nil {
			t.Fatalf("RegisterTenant(%s): %v", id, err)
		}
		if err := tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte(id+"-pass"))); err != nil {
			t.Fatalf("Initialize(%s): %v", id, err)
		}
	}
	system, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, sysBarrier, logger)
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	homes := &tenantStoreHomes{stores: make(map[string]*kvstoretest.GuardedMemoryStore)}
	if err := system.StoreCredential(ctx, "db-pass", []byte("system-secret")); err != nil {
		t.Fatalf("StoreCredential(system): %v", err)
	}

	t.Run("system tenant", func(t *testing.T) {
		for _, id := range []string{"", "system"} {
			st, err := TenantStore(ctx, nil, nil, system, id)
			if err != nil || st != system {
				t.Fatalf("TenantStore(%q) = %p, %v; want the system service", id, st, err)
			}
		}
	})

	t.Run("tenant reads its own store", func(t *testing.T) {
		acme, err := TenantStore(ctx, registry, homes, system, "acme")
		if err != nil {
			t.Fatalf("TenantStore(acme): %v", err)
		}
		if acme == system {
			t.Fatal("TenantStore(acme) returned the system service")
		}
		if _, err := acme.RetrieveCredentialBuffer(ctx, "db-pass"); !errors.Is(err, ErrCredentialNotFound) {
			t.Fatalf("acme read the system credential: err = %v, want ErrCredentialNotFound", err)
		}
		if err := acme.StoreCredential(ctx, "db-pass", []byte("acme-secret")); err != nil {
			t.Fatalf("StoreCredential(acme): %v", err)
		}
		again, err := TenantStore(ctx, registry, homes, system, "acme")
		if err != nil {
			t.Fatalf("TenantStore(acme) again: %v", err)
		}
		buf, err := again.RetrieveCredentialBuffer(ctx, "db-pass")
		if err != nil {
			t.Fatalf("Retrieve(acme): %v", err)
		}
		if got := tenantStoreValue(t, buf); got != "acme-secret" {
			t.Fatalf("acme db-pass = %q, want acme-secret", got)
		}
		buf, err = system.RetrieveCredentialBuffer(ctx, "db-pass")
		if err != nil {
			t.Fatalf("Retrieve(system): %v", err)
		}
		if got := tenantStoreValue(t, buf); got != "system-secret" {
			t.Fatalf("system db-pass = %q, want system-secret", got)
		}
		globex, err := TenantStore(ctx, registry, homes, system, "globex")
		if err != nil {
			t.Fatalf("TenantStore(globex): %v", err)
		}
		if _, err := globex.RetrieveCredentialBuffer(ctx, "db-pass"); !errors.Is(err, ErrCredentialNotFound) {
			t.Fatalf("globex read another store: err = %v, want ErrCredentialNotFound", err)
		}
	})

	t.Run("refusals", func(t *testing.T) {
		var nilRegistry *seal.BarrierRegistry
		cases := []struct {
			name     string
			barriers TenantBarriers
			homes    *tenantStoreHomes
			tenantID string
			want     error
		}{
			{"unknown tenant", registry, homes, "initech", ErrNoTenantBarrier},
			{"no barriers", nil, homes, "acme", ErrTenantBarriersUnbound},
			{"nil registry", nilRegistry, homes, "acme", ErrTenantBarriersUnbound},
			{"no homes", registry, nil, "acme", ErrTenantHomesUnbound},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var src tenant.HomeStoreSource
				if tc.homes != nil {
					src = tc.homes
				}
				st, err := TenantStore(ctx, tc.barriers, src, system, tc.tenantID)
				if st != nil || !errors.Is(err, tc.want) {
					t.Fatalf("TenantStore = %p, %v; want %v", st, err, tc.want)
				}
			})
		}
		if _, err := TenantStore(ctx, registry, homes, system, "initech"); !errors.Is(err, seal.ErrTenantNotFound) {
			t.Errorf("unknown tenant: err = %v, want it to wrap seal.ErrTenantNotFound", err)
		}
		cause := errors.New("home unavailable")
		_, err := TenantStore(ctx, registry, &tenantStoreHomes{err: cause}, system, "acme")
		var homeErr *TenantHomeStoreError
		if !errors.As(err, &homeErr) || !errors.Is(err, cause) {
			t.Errorf("home store failure: err = %v, want *TenantHomeStoreError wrapping the cause", err)
		}
	})

	t.Run("sealed tenant", func(t *testing.T) {
		tb, err := registry.GetTenant("globex")
		if err != nil {
			t.Fatalf("GetTenant: %v", err)
		}
		if err := tb.Barrier().Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		st, err := TenantStore(ctx, registry, homes, system, "globex")
		if st != nil || !errors.Is(err, ErrTenantBarrierSealed) || !errors.Is(err, seal.ErrBarrierSealed) {
			t.Fatalf("TenantStore(sealed) = %p, %v; want ErrTenantBarrierSealed wrapping seal.ErrBarrierSealed", st, err)
		}
	})
}
