// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package seal_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestReplaceTenantBarrierKeepsTheVolumeDataRoot: the encryption-migration
// commit replaces a volume tenant's barrier over the same data, so the
// tenant's data root must resolve through the replacement. A root lost
// here sends the tenant's standalone home to an empty directory and
// refuses the tenant's next migration.
func TestReplaceTenantBarrierKeepsTheVolumeDataRoot(t *testing.T) {
	ctx := context.Background()
	system, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	reg, _, alloc := sealtest.PooledRegistry(t, system)
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	dataRoot, tb, err := reg.RegisterVolumeTenant(ctx, "vt", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}

	replacement := seal.WrapTenantBarrier("vt", tb.Barrier())
	if err := reg.ReplaceTenantBarrier("vt", replacement); err != nil {
		t.Fatalf("ReplaceTenantBarrier: %v", err)
	}
	root, got, ok := reg.VolumeTenantDataRoot("vt")
	if !ok || got != replacement || root != dataRoot {
		t.Fatalf("VolumeTenantDataRoot = %q, replacement=%v, %v; want %q through the replacement",
			root, got == replacement, ok, dataRoot)
	}
}

// TestReplaceTenantBarrierKeepsTheIncarnation: a migration's replacement
// barrier serves the same incarnation of the tenant, so handles bound to the
// tenant follow it; a tenant registered again under a removed ID is a new
// incarnation, which no handle of the first reaches.
func TestReplaceTenantBarrierKeepsTheIncarnation(t *testing.T) {
	ctx := context.Background()
	system, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	reg, _, alloc := sealtest.PooledRegistry(t, system)
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	_, tb, err := reg.RegisterVolumeTenant(ctx, "vt", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if other := seal.WrapTenantBarrier("vt", tb.Barrier()); homecoord.SameIncarnation(other, tb) {
		t.Fatal("a barrier the registry never installed shares the tenant's incarnation")
	}
	replacement := seal.WrapTenantBarrier("vt", tb.Barrier())
	if err := reg.ReplaceTenantBarrier("vt", replacement); err != nil {
		t.Fatalf("ReplaceTenantBarrier: %v", err)
	}
	if !homecoord.SameIncarnation(replacement, tb) || !homecoord.SameIncarnation(tb, replacement) {
		t.Fatal("the migration's replacement barrier is a new incarnation of the tenant")
	}
	if err := reg.UnregisterTenant("vt"); err != nil {
		t.Fatalf("UnregisterTenant: %v", err)
	}
	_, again, err := reg.RegisterVolumeTenant(ctx, "vt", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant again: %v", err)
	}
	if homecoord.SameIncarnation(again, tb) || homecoord.SameIncarnation(again, replacement) {
		t.Fatal("a tenant registered again under the ID shares the removed incarnation")
	}
}

// TestPooledRegistrationRecordsTheDataRoot: a tenant registered on its
// assigned pool through RegisterTenantPooledWithStrategy or
// RegisterTenantPooledShamir resolves the same data root a restart's
// re-attach does (RequireInsideLocalPool), so its stores, its standalone
// home among them, open the same directory before and after a restart.
func TestPooledRegistrationRecordsTheDataRoot(t *testing.T) {
	if seal.FIPSEnabled() {
		t.Parallel()
	}
	ctx := context.Background()
	system, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	reg, _, _ := sealtest.PooledRegistry(t, system)
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	register := map[string]func(string) (*seal.TenantBarrier, error){
		"strategy": func(id string) (*seal.TenantBarrier, error) {
			return reg.RegisterTenantPooledWithStrategy(ctx, id, seal.NewNoneStrategy())
		},
		"shamir": func(id string) (*seal.TenantBarrier, error) {
			return reg.RegisterTenantPooledShamir(ctx, id, 2, 3, 0)
		},
	}
	for name, fn := range register {
		t.Run(name, func(t *testing.T) {
			id := "pooled-" + name
			tb, err := fn(id)
			if err != nil {
				t.Fatalf("register: %v", err)
			}
			want, err := reg.RequireInsideLocalPool(ctx, id)
			if err != nil {
				t.Fatalf("RequireInsideLocalPool: %v", err)
			}
			root, got, ok := reg.VolumeTenantDataRoot(id)
			if !ok || got != tb || root == "" || root != want {
				t.Fatalf("VolumeTenantDataRoot = %q, same barrier=%v, %v; want %q", root, got == tb, ok, want)
			}
		})
	}
}
