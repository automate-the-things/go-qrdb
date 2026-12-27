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

package server

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// acmeUnit is the backup unit of tenant acme, whose catalog record says
// whether the system barrier unseals it.
func acmeUnit(autoUnseal bool) service.BackupUnit {
	rec := `{"id":"acme","isolation_type":"volume"}`
	if autoUnseal {
		rec = `{"id":"acme","isolation_type":"volume","barrier_auto_unseal":true}`
	}
	return service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Record: []byte(rec)}
}

// restoreAllocator is the volume allocator of a registry that
// newVolumePooledRegistry built.
func restoreAllocator(t *testing.T, reg *seal.BarrierRegistry) volume.Allocator {
	t.Helper()
	v, ok := testVolumeAllocators.Load(reg)
	if !ok {
		t.Fatal("no allocator for the registry")
	}
	return v.(volume.Allocator)
}

// wantNoTenant fails unless nothing of the tenant is left: no barrier, no
// pool assignment.
func wantNoTenant(t *testing.T, reg *seal.BarrierRegistry, alloc volume.Allocator, id string) {
	t.Helper()
	if _, err := reg.GetTenant(id); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Errorf("GetTenant %s = %v; want ErrTenantNotFound", id, err)
	}
	var notFound *volume.AssignmentNotFoundError
	if _, err := alloc.Resolve(context.Background(), id); !errors.As(err, &notFound) {
		t.Errorf("Resolve %s = %v; want AssignmentNotFoundError (assignment and reservation released)", id, err)
	}
}

// A discard releases the barrier, the data and the pool assignment, with the
// tenant's host running, and one that finds nothing to discard succeeds.
func TestStandaloneTenantHooks_DiscardReleasesTheTenantFully(t *testing.T) {
	ctx := context.Background()
	reg, hosts, _ := shardUnitRegistry(t)
	alloc := restoreAllocator(t, reg)
	hooks := StandaloneTenantHooks(reg, hosts)

	if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	root, err := reg.RequireInsideLocalPool(ctx, "acme")
	if err != nil {
		t.Fatalf("data root after Create: %v", err)
	}
	svc, err := hosts.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	putAll(t, svc, "old-", "k")

	if err := hooks.Discard(ctx, "acme"); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if err := svc.KV.Put(ctx, "k", []byte("late")); err == nil {
		t.Error("the discarded tenant's host still takes writes")
	}
	wantNoTenant(t, reg, alloc, "acme")
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("data root after Discard = %v; want it removed", err)
	}
	if err := hooks.Discard(ctx, "acme"); err != nil {
		t.Errorf("Discard of a tenant that is gone = %v; want nil", err)
	}

	// A tenant created again under the id starts clean.
	if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
		t.Fatalf("Create after Discard: %v", err)
	}
	if svc, err = hosts.Services(ctx, "acme"); err != nil {
		t.Fatalf("Services after the second Create: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, svc.KV.Get, "k"); err == nil {
		t.Errorf("the tenant created again reads %q of the discarded one", got)
	}
}

// keepingAllocator refuses to release an assignment while err is set.
type keepingAllocator struct {
	volume.Allocator
	err error
}

func (a *keepingAllocator) Release(ctx context.Context, tenantID string) error {
	if a.err != nil {
		return a.err
	}
	return a.Allocator.Release(ctx, tenantID)
}

// A discard that cannot finish says so, and succeeds when it runs again.
func TestStandaloneTenantHooks_FailedDiscardIsReportedAndRunsAgain(t *testing.T) {
	ctx := context.Background()
	alloc := &keepingAllocator{}
	reg := newVolumePooledRegistry(t)
	alloc.Allocator = restoreAllocator(t, reg)
	reg.Attach(seal.WithVolumeAllocator(alloc))
	hooks := StandaloneTenantHooks(reg, nil)
	if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	alloc.err = errors.New("catalog down")
	if err := hooks.Discard(ctx, "acme"); !errors.Is(err, alloc.err) {
		t.Fatalf("Discard = %v; want the allocator's error", err)
	}
	alloc.err = nil
	if err := hooks.Discard(ctx, "acme"); err != nil {
		t.Fatalf("second Discard: %v", err)
	}
	wantNoTenant(t, reg, alloc, "acme")
}

// A tenant whose host does not stop keeps its barrier and its data, which the
// host may still hold open, until a discard finds the host gone.
func TestStandaloneTenantHooks_DiscardKeepsTheDataOfAHostThatDoesNotStop(t *testing.T) {
	ctx := context.Background()
	reg, hosts, _ := shardUnitRegistry(t, "acme")
	hooks := StandaloneTenantHooks(reg, hosts)
	root, err := reg.RequireInsideLocalPool(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	// Close reports the shard it no longer finds.
	hosts.mu.Lock()
	host := hosts.hosts["acme"]
	hosts.mu.Unlock()
	if err := host.host.StopShard(tenantHostShardID); err != nil {
		t.Fatalf("StopShard: %v", err)
	}

	var hostErr *TenantHostError
	if err := hooks.Discard(ctx, "acme"); !errors.As(err, &hostErr) || hostErr.Op != "stop-shard" {
		t.Fatalf("Discard = %v; want the host's error", err)
	}
	if _, err := reg.GetTenant("acme"); err != nil {
		t.Errorf("GetTenant after the failed Discard = %v; want the barrier kept", err)
	}
	if _, err := os.Stat(root); err != nil {
		t.Errorf("data root after the failed Discard: %v", err)
	}
	if err := hooks.Discard(ctx, "acme"); err != nil {
		t.Fatalf("second Discard: %v", err)
	}
	wantNoTenant(t, reg, restoreAllocator(t, reg), "acme")
}

// A barrier that does not initialize leaves nothing of the tenant behind,
// also when the restore's own context has ended, and a data root that holds
// data refuses the unit and stays as it is.
func TestStandaloneTenantHooks_FailedInitializeLeavesNoTenant(t *testing.T) {
	t.Run("the barrier does not initialize", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		strategy, err := seal.NewSoftwareStrategy(ctx, []byte("failed-init-test"))
		if err != nil {
			t.Fatal(err)
		}
		system, err := seal.NewStorageBarrier(volTestLogger(), seal.NewMemoryBackend(),
			seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
		if err != nil {
			t.Fatal(err)
		}
		if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
			t.Fatal(err)
		}
		// The recoverer runs while the tenant registers: the system barrier
		// seals and the restore's context ends right before the initialize.
		reg, _, alloc := sealtest.PooledRegistry(t, system, seal.WithMigrationRecoverer(
			func(context.Context, seal.StorageBackend, string) error {
				cancel()
				return system.Seal()
			}))

		err = StandaloneTenantHooks(reg, nil).Create(ctx, acmeUnit(true))
		if !errors.Is(err, seal.ErrNoAvailableStrategy) {
			t.Fatalf("Create under a sealed system barrier = %v; want the initialize's ErrNoAvailableStrategy", err)
		}
		var discardErr *TenantHostError
		if errors.As(err, &discardErr) {
			t.Errorf("the discard after the failed initialize failed: %v", discardErr)
		}
		wantNoTenant(t, reg, alloc, "acme")
	})

	t.Run("the location holds data", func(t *testing.T) {
		ctx := context.Background()
		reg, hosts, _ := shardUnitRegistry(t)
		alloc := restoreAllocator(t, reg)
		hooks := StandaloneTenantHooks(reg, hosts)
		if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
			t.Fatalf("first Create: %v", err)
		}
		if err := reg.ReleaseTenant(ctx, "acme"); err != nil {
			t.Fatalf("ReleaseTenant: %v", err)
		}
		err := hooks.Create(ctx, acmeUnit(true))
		var notEmpty *service.RestoreTargetNotEmptyError
		if !errors.As(err, &notEmpty) || notEmpty.Unit != "tenant/acme" {
			t.Fatalf("Create over a data root holding data = %v; want RestoreTargetNotEmptyError", err)
		}
		var occupied *seal.TenantLocationOccupiedError
		if !errors.As(err, &occupied) {
			t.Fatalf("Create over a data root holding data = %v; want TenantLocationOccupiedError", err)
		}
		if _, err := alloc.Resolve(ctx, "acme"); err != nil {
			t.Errorf("Resolve after the refused Create = %v; want the surviving data's assignment kept", err)
		}
		if _, err := hooks.Home(ctx, "acme"); !errors.Is(err, seal.ErrTenantNotFound) {
			t.Errorf("Home of the refused tenant = %v; want ErrTenantNotFound", err)
		}
		if root, err := reg.RequireInsideLocalPool(ctx, "acme"); err != nil {
			t.Errorf("data root after the refused Create: %v", err)
		} else if entries, err := os.ReadDir(root); err != nil || len(entries) == 0 {
			t.Errorf("data root holds %d entries, %v; want the surviving data kept", len(entries), err)
		}
	})

	t.Run("the tenant is registered", func(t *testing.T) {
		ctx := context.Background()
		reg, hosts, _ := shardUnitRegistry(t, "acme")
		if err := StandaloneTenantHooks(reg, hosts).Create(ctx, acmeUnit(true)); !errors.Is(err, seal.ErrTenantAlreadyExists) {
			t.Fatalf("Create over a registered tenant = %v; want ErrTenantAlreadyExists", err)
		}
		if tb, err := reg.GetTenant("acme"); err != nil || tb.IsSealed() {
			t.Errorf("the registered tenant's barrier = %v; want it untouched", err)
		}
	})
}
