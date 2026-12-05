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
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
)

// strictRaftTenant answers tenant id as a dedicated-raft tenant whose own
// isolation policy is strict; every other tenant as stored.
type strictRaftTenant struct {
	tenant.TenantServicer
	id string
}

func (s strictRaftTenant) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, err := s.TenantServicer.GetTenant(ctx, tenantID)
	if err != nil || tenantID != s.id {
		return info, err
	}
	cp := *info
	cp.IsolationType = tenant.IsolationRaft
	cp.IsolationPolicy = tenant.TenantIsolationPolicyStrict
	return &cp, nil
}

// strictHomeGroupNode is a clustered node whose isolated tenants' homes are
// their Raft home groups (AttachTenantHomes): "acme" is strict and dedicated,
// "beta" a prefix tenant. It returns the node and acme's home group store.
func strictHomeGroupNode(t *testing.T, unsealed bool, homeErr error) (*Node, *mapKVServicer) {
	t.Helper()
	ctx := context.Background()
	reg := newHomeRegistry(t)
	if unsealed {
		strategy, err := seal.NewSoftwareStrategy(ctx, []byte("acme-passphrase"))
		if err != nil {
			t.Fatalf("NewSoftwareStrategy: %v", err)
		}
		tb, err := reg.RegisterTenant(ctx, "acme", seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
		if err != nil {
			t.Fatalf("RegisterTenant: %v", err)
		}
		if err := tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte("acme-passphrase"))); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
	}
	shared := kvstore.NewMemoryKVStore()
	tenants, err := tenant.NewKVTenantService(shared, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	for _, id := range []string{"acme", "beta"} {
		if _, err := tenants.CreateTenant(ctx, id, id, tenant.IsolationPrefix); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}
	strict := strictRaftTenant{TenantServicer: tenants, id: "acme"}
	resolver, err := tenant.NewStoreResolver(shared, reg, strict)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	n := &Node{StoreResolver: resolver, Tenant: strict, Database: &provisioningDatabase{}}
	group := newMapKVServicer()
	// The completion's conditional delete (tenantadmin.KVStore.Delete).
	group.compareAndDeleteFn = func(_ context.Context, key string, expected []byte) (bool, error) {
		group.mu.Lock()
		defer group.mu.Unlock()
		cur, ok := group.tx.data[key]
		if !ok || !bytes.Equal(cur.Value, expected) {
			return false, nil
		}
		delete(group.tx.data, key)
		return true, nil
	}
	if !AttachTenantHomes(n, &fakeHomeServices{svcs: &server.DatabaseServices{KV: group, Transaction: group}, err: homeErr}) {
		t.Fatal("AttachTenantHomes = false, want true")
	}
	return n, group
}

// TestPendingAccountStores_StrictTenantInHomeGroup is the raft mode of the
// standalone TestPendingAdmins_StrictTenantKeptInHomeNotPlatform: a strict
// tenant's pending first admin and SO are written to its home group, read
// back from it for the completion, and never reach platform storage.
func TestPendingAccountStores_StrictTenantInHomeGroup(t *testing.T) {
	ctx := context.Background()
	n, group := strictHomeGroupNode(t, true, nil)
	platform := kvstore.NewMemoryKVStore()
	admins, sos := n.newPendingAccountStores(platform)
	for name, s := range map[string]struct {
		routed, platform tenantadmin.Store
	}{
		"admin": {admins, tenantadmin.NewKVStore(platform)},
		"so":    {sos, tenantadmin.NewSOKVStore(platform)},
	} {
		t.Run(name, func(t *testing.T) {
			before := len(group.keysWithPrefix(""))
			if err := s.routed.Create(ctx, "acme", &tenantadmin.Pending{Username: "acme-admin", Thumbprint: "tp"}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			if got, err := s.platform.Get(ctx, "acme"); err != nil || got != nil {
				t.Fatalf("platform storage holds the strict tenant's pending %s (%+v, err=%v)", name, got, err)
			}
			if after := len(group.keysWithPrefix("")); after <= before {
				t.Fatalf("the home group's store gained no key (%d -> %d)", before, after)
			}
			got, err := s.routed.Get(ctx, "acme")
			if err != nil || got == nil || got.Username != "acme-admin" {
				t.Fatalf("Get from the home group = %+v, err=%v; want acme-admin", got, err)
			}
			if deleted, err := s.routed.Delete(ctx, "acme", got); err != nil || !deleted {
				t.Fatalf("Delete = %v, %v; want true, nil", deleted, err)
			}
		})
	}
}

// TestPendingAccountStores_NonStrictTenantOnPlatform: a tenant that is not
// strict keeps its pending admin on platform storage, unchanged.
func TestPendingAccountStores_NonStrictTenantOnPlatform(t *testing.T) {
	ctx := context.Background()
	n, group := strictHomeGroupNode(t, true, nil)
	platform := kvstore.NewMemoryKVStore()
	admins, _ := n.newPendingAccountStores(platform)
	if err := admins.Create(ctx, "beta", &tenantadmin.Pending{Username: "beta-admin", Thumbprint: "tp"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if got, err := tenantadmin.NewKVStore(platform).Get(ctx, "beta"); err != nil || got == nil {
		t.Fatalf("platform pending admin of a prefix tenant = %+v, err=%v", got, err)
	}
	if keys := group.keysWithPrefix(""); len(keys) != 0 {
		t.Fatalf("a prefix tenant's pending admin reached a home group: %v", keys)
	}
}

// TestPendingAccountStores_StrictTenantHomeUnreachableFailsClosed: the home
// group cannot be reached, or the tenant's barrier is sealed (a self-managed
// tenant at onboarding), so the record is refused and named, never written to
// platform storage.
func TestPendingAccountStores_StrictTenantHomeUnreachableFailsClosed(t *testing.T) {
	down := errors.New("home group down")
	for name, tc := range map[string]struct {
		unsealed bool
		homeErr  error
		cause    error
	}{
		"home group down": {unsealed: true, homeErr: down, cause: down},
		"barrier sealed":  {unsealed: false, cause: tenant.ErrTenantSealed},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			n, group := strictHomeGroupNode(t, tc.unsealed, tc.homeErr)
			platform := kvstore.NewMemoryKVStore()
			admins, sos := n.newPendingAccountStores(platform)
			for account, s := range map[string]tenantadmin.Store{"admin": admins, "security officer": sos} {
				err := s.Create(ctx, "acme", &tenantadmin.Pending{Username: "acme-admin", Thumbprint: "tp"})
				var refused *StrictTenantPendingAccountError
				if !errors.As(err, &refused) || refused.TenantID != "acme" || refused.Account != account || !errors.Is(err, tc.cause) {
					t.Fatalf("%s Create = %v; want *StrictTenantPendingAccountError for acme wrapping %v", account, err, tc.cause)
				}
			}
			if got, err := tenantadmin.NewKVStore(platform).Get(ctx, "acme"); err != nil || got != nil {
				t.Fatalf("platform storage holds the refused pending admin (%+v, err=%v)", got, err)
			}
			if keys := group.keysWithPrefix(""); len(keys) != 0 {
				t.Fatalf("the refused record reached the home group: %v", keys)
			}
		})
	}
}
