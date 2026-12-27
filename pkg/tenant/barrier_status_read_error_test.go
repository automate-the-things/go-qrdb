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

package tenant

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

var errBarrierMetadataRead = errors.New("tenant test: injected barrier metadata read failure")

// unreadableBarrierMetadata fails every read of a barrier's metadata record.
type unreadableBarrierMetadata struct{ seal.StorageBackend }

func (b unreadableBarrierMetadata) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "root-key.meta") {
		return nil, errBarrierMetadataRead
	}
	return b.StorageBackend.Get(ctx, key)
}

// reregisterOver registers tenantID's barrier over store, as a restart does,
// in place of the one registered.
func reregisterOver(t *testing.T, reg *seal.BarrierRegistry, tenantID string, store seal.StorageBackend) *seal.TenantBarrier {
	t.Helper()
	ctx := context.Background()
	if err := reg.ReleaseTenant(ctx, tenantID); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	tb, err := reg.RegisterTenant(ctx, tenantID, store, seal.BarrierConfig{}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	return tb
}

// TestTenantBarrier_UnreadableStatus: every reader of a tenant barrier's
// status answers its failed read or refuses on it, and none takes the barrier
// for one never initialized.
func TestTenantBarrier_UnreadableStatus(t *testing.T) {
	const tenantID = "acme"
	ctx := WithTenantID(context.Background(), tenantID)
	svc, reg, hook := newHookService(t)
	if _, err := svc.CreateTenant(context.Background(), tenantID, tenantID, "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	store := seal.NewMemoryBackend()
	tb := reregisterOver(t, reg, tenantID, unreadableBarrierMetadata{store})
	hook.reset()

	wantRefusal := func(t *testing.T, op string, err error) {
		t.Helper()
		var barrierErr *BarrierError
		if !errors.Is(err, errBarrierMetadataRead) || !errors.As(err, &barrierErr) || barrierErr.Op != op {
			t.Fatalf("err = %v, want the read's error in a BarrierError with op %q", err, op)
		}
	}
	t.Run("status", func(t *testing.T) {
		st, err := svc.TenantBarrierStatus(ctx, tenantID)
		wantRefusal(t, "status", err)
		if st != nil {
			t.Fatalf("status = %+v, want none", st)
		}
	})
	t.Run("init checks", func(t *testing.T) {
		_, err := svc.requireUninitialized(ctx, tenantID, seal.NewNoneStrategy())
		wantRefusal(t, "initialize", err)
		_, err = requireNoRootKey(ctx, tenantID, tb)
		wantRefusal(t, "initialize", err)
	})
	t.Run("repeated request", func(t *testing.T) {
		if svc.repeatedHolds(tenantID, seal.ErrAlreadyInitialized) {
			t.Fatal("a status that cannot be read confirmed a repeated init")
		}
	})
	t.Run("home leadership", func(t *testing.T) {
		svc.HomeLeadershipGained(ctx, tenantID)
		if got := hook.count(); got != 0 {
			t.Fatalf("hook fired %d times over an unreadable barrier, want 0", got)
		}
	})
}

// TestTenantBarrierStatus_InitializedWithoutMetadata: a restarted tenant
// barrier that kept no metadata is initialized and sealed.
func TestTenantBarrierStatus_InitializedWithoutMetadata(t *testing.T) {
	const tenantID = "acme"
	ctx := WithTenantID(context.Background(), tenantID)
	svc, reg, _ := newHookService(t)
	if _, err := svc.CreateTenant(context.Background(), tenantID, tenantID, "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	store := seal.NewMemoryBackend()
	if err := reregisterOver(t, reg, tenantID, store).Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := store.Delete(ctx, tenantID+"/tenant/"+tenantID+"/root-key.meta"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	reregisterOver(t, reg, tenantID, store)

	st, err := svc.TenantBarrierStatus(ctx, tenantID)
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	if !st.Sealed || !st.Initialized {
		t.Fatalf("status = %+v, want sealed and initialized", st)
	}
	if _, err := svc.requireUninitialized(ctx, tenantID, seal.NewNoneStrategy()); !errors.Is(err, seal.ErrAlreadyInitialized) {
		t.Fatalf("requireUninitialized = %v, want seal.ErrAlreadyInitialized", err)
	}
}

// TestTenantBarrierUnseal_CorruptRootKeyIsReturned: a none statement is not
// tried on a barrier whose root key record does not say what seals it.
func TestTenantBarrierUnseal_CorruptRootKeyIsReturned(t *testing.T) {
	ctx := WithTenantID(context.Background(), "acme")
	for name, record := range map[string]string{"does not parse": "not-json", "names no strategy": "{}"} {
		t.Run(name, func(t *testing.T) {
			f := newProviderUnsealFixture(t, seal.NewNoneStrategy())
			store := seal.NewMemoryBackend()
			if err := store.Put(ctx, "acme/tenant/acme/root-key", []byte(record)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reregisterOver(t, f.svc.registry, "acme", store)

			if err := f.svc.TenantBarrierUnseal(ctx, "acme", []byte("unused")); !errors.Is(err, seal.ErrCorruptRootKey) {
				t.Fatalf("TenantBarrierUnseal = %v, want seal.ErrCorruptRootKey", err)
			}
			if len(f.provider.requests) != 0 {
				t.Fatalf("provider requests = %+v, want none", f.provider.requests)
			}
		})
	}
}
