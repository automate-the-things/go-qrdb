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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// hookedReclaimer is an identityReclaimer that runs at, if set, before it
// reclaims: the window in which a host role reconcile races the rollback.
type hookedReclaimer struct {
	identityReclaimer
	at func(tenantID string)
}

func (r *hookedReclaimer) ReclaimTenantKeyspace(ctx context.Context, tenantID string) error {
	if r.at != nil {
		r.at(tenantID)
	}
	return r.identityReclaimer.ReclaimTenantKeyspace(ctx, tenantID)
}

// hostRoleWrite is a host role reconcile's write of key under tenantID's
// identity namespace, made as lifecycle.BuiltInRoleSeeder makes it: only
// while the tenant's tombstone is absent and its record present. It reports
// whether the write landed.
func hostRoleWrite(t *testing.T, store undoStore, tenantID, key string) bool {
	t.Helper()
	ctx := context.Background()
	if ts, err := store.Get(ctx, tombstoneKey(tenantID)); err == nil && ts != nil {
		return false
	}
	if rec, err := store.Get(ctx, MetadataKey(tenantID)); err != nil || rec == nil {
		return false
	}
	if err := store.Put(ctx, IdentityNamespace(tenantID)+key, []byte("role")); err != nil {
		t.Fatalf("role write: %v", err)
	}
	return true
}

// TestCreateTenant_RefusedClaimReclaimsRolesSeededMeanwhile (#2330): a host
// role reconcile commits a role after the record is published and before the
// init claim fails. The rollback fences the id with a tombstone before it
// reclaims, so no role write lands after the reclaim, and nothing of the
// undone create outlives it: the identity namespace is empty, the id is
// released for reuse and a create of it takes the tombstone.
func TestCreateTenant_RefusedClaimReclaimsRolesSeededMeanwhile(t *testing.T) {
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	reg := newTestBarrierRegistry(t)
	book := &claimHookBook{bookDouble: &bookDouble{err: errors.New("claim refused")}}
	reclaimer := &hookedReclaimer{identityReclaimer: identityReclaimer{store: store}}
	ents := raftEntitlements()
	ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeBarrier, quota.IsolationModeVolume)
	ents.AllowVolumeStorage = true
	ents.AllowSystemManagedBarrier = true
	svc, err := NewTenantService(store, reg, testLogger(),
		WithDefaultEntitlements(ents), WithVolumeAllocator(volumeAllocatorFor(t, reg)),
		WithBarrierInitBook(book), WithKeyspaceReclaimer(reclaimer),
		// The tenant-undo feature is active, so the undone id is released
		// for reuse rather than retired.
		WithTenantUndoGate(undoActive), WithNodeID("node-a"), WithUndoCleanupRoster(rosterOf("node-a")))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	svc.SetPlatformInitSigner(&platformSignerDouble{raw: []byte("signed")})

	book.during = func() {
		if !hostRoleWrite(t, store, "acme", "roles/admin") {
			t.Fatal("the host role write before the claim was refused; the test needs it committed")
		}
	}
	var fencedAtReclaim, lateWrite bool
	reclaimer.at = func(tenantID string) {
		ts, err := store.Get(ctx, tombstoneKey(tenantID))
		fencedAtReclaim = err == nil && ts != nil
		lateWrite = hostRoleWrite(t, store, tenantID, "roles/late")
	}

	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationVolume, WithBarrierAutoUnseal(true), testFirstAdmin()); err == nil {
		t.Fatal("CreateTenant succeeded over a refused claim")
	}
	if !fencedAtReclaim || reclaimer.unfenced {
		t.Fatal("the rollback reclaimed the identity namespace with no tombstone fencing the id")
	}
	if lateWrite {
		t.Fatal("a host role write landed during the rollback's reclaim")
	}
	if keys, err := store.List(ctx, IdentityNamespace("acme")); err != nil || len(keys) != 0 {
		t.Fatalf("identity namespace after the rollback = %v (%v), want empty", keys, err)
	}
	// The id is released for reuse: on this branch an undone create leaves an
	// undone, torn-down tombstone that the next create of the id takes once
	// every serving node has acknowledged the cleanup.
	ts, present, err := readTombstone(ctx, store.Get, "acme")
	if err != nil || !present || ts.State != TombstoneUndone || !ts.TornDown {
		t.Fatalf("tombstone after the rollback = %+v present=%v (%v), want an undone, torn-down one (the id released)", ts, present, err)
	}
	if _, err := svc.GetTenant(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("GetTenant after the rollback = %v, want ErrTenantNotFound", err)
	}

	book.during, reclaimer.at, book.err = nil, nil, nil
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationVolume, WithBarrierAutoUnseal(true), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant again after the rollback: %v", err)
	}
	if _, err := store.Get(ctx, tombstoneKey("acme")); !errors.Is(err, seal.ErrSecretNotFound) {
		t.Fatalf("tombstone after the id's reuse: %v, want it removed", err)
	}
}

// TestCreateTenant_RefusedClaimFailedReclaimRefusesAHostRoleWrite (#2330):
// a rollback whose reclaim fails leaves the id fenced, so a host role write
// guarded as the seeder guards it does not land over what it could not
// reclaim. TestCreateTenant_ARefusedPlatformClaimFailedReclaimLeavesIDFenced
// holds the tombstone and the refused re-create.
func TestCreateTenant_RefusedClaimFailedReclaimRefusesAHostRoleWrite(t *testing.T) {
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	reg := newTestBarrierRegistry(t)
	book := &bookDouble{err: errors.New("claim refused")}
	ents := raftEntitlements()
	ents.AllowVolumeStorage = true
	ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeVolume)
	ents.AllowSystemManagedBarrier = true
	svc, err := NewTenantService(store, reg, testLogger(),
		WithDefaultEntitlements(ents), WithVolumeAllocator(volumeAllocatorFor(t, reg)),
		WithBarrierInitBook(book), WithKeyspaceReclaimer(&recordingReclaimer{err: errors.New("reclaim failed")}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	svc.SetPlatformInitSigner(&platformSignerDouble{raw: []byte("signed")})

	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationVolume, WithBarrierAutoUnseal(true), testFirstAdmin()); err == nil {
		t.Fatal("CreateTenant succeeded over a refused claim")
	}
	if hostRoleWrite(t, store, "acme", "roles/admin") {
		t.Fatal("a host role write landed on an id left fenced")
	}
}
