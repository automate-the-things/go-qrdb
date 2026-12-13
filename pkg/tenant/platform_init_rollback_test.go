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

// seedingBook is a bookDouble whose claim first runs during, the window in
// which the tenant record is published but the create not yet provisioned.
type seedingBook struct {
	*bookDouble
	during func()
}

func (b *seedingBook) ClaimTenantInit(ctx context.Context, tenantID string, strategy seal.StrategyID, keyRef string, statement []byte) error {
	if b.during != nil {
		b.during()
	}
	return b.bookDouble.ClaimTenantInit(ctx, tenantID, strategy, keyRef, statement)
}

// identityReclaimer reclaims a tenant's identity namespace from store, as the
// keyspace reclaimer does, and runs at, if set, before it does.
type identityReclaimer struct {
	store *seal.MemoryBackend
	at    func(tenantID string)
}

func (r *identityReclaimer) ReclaimTenantKeyspace(ctx context.Context, tenantID string) error {
	if r.at != nil {
		r.at(tenantID)
	}
	keys, err := r.store.List(ctx, IdentityNamespace(tenantID))
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := r.store.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// hostRoleWrite is a host role reconcile's write of key under tenantID's
// identity namespace, made as lifecycle.BuiltInRoleSeeder makes it: only
// while the tenant's tombstone is absent and its record present. It reports
// whether the write landed.
func hostRoleWrite(t *testing.T, store *seal.MemoryBackend, tenantID, key string) bool {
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
// reclaims, so no role write lands after the reclaim, and it removes the
// tombstone only once the identity namespace is empty: nothing of the undone
// create outlives it, and the id can be created again.
func TestCreateTenant_RefusedClaimReclaimsRolesSeededMeanwhile(t *testing.T) {
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	reg := newTestBarrierRegistry(t)
	book := &seedingBook{bookDouble: &bookDouble{err: errors.New("claim refused")}}
	reclaimer := &identityReclaimer{store: store}
	ents := raftEntitlements()
	ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeBarrier, quota.IsolationModeVolume)
	ents.AllowVolumeStorage = true
	ents.AllowSystemManagedBarrier = true
	svc, err := NewTenantService(store, reg, testLogger(),
		WithDefaultEntitlements(ents), WithVolumeAllocator(volumeAllocatorFor(t, reg)),
		WithBarrierInitBook(book), WithKeyspaceReclaimer(reclaimer))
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
	if !fencedAtReclaim {
		t.Fatal("the rollback reclaimed the identity namespace with no tombstone fencing the id")
	}
	if lateWrite {
		t.Fatal("a host role write landed during the rollback's reclaim")
	}
	if keys, err := store.List(ctx, IdentityNamespace("acme")); err != nil || len(keys) != 0 {
		t.Fatalf("identity namespace after the rollback = %v (%v), want empty", keys, err)
	}
	if _, err := store.Get(ctx, tombstoneKey("acme")); !errors.Is(err, seal.ErrSecretNotFound) {
		t.Fatalf("tombstone after the rollback: %v, want it removed (the id released)", err)
	}
	if _, err := svc.GetTenant(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("GetTenant after the rollback = %v, want ErrTenantNotFound", err)
	}

	book.during, reclaimer.at, book.err = nil, nil, nil
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationVolume, WithBarrierAutoUnseal(true), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant again after the rollback: %v", err)
	}
}

// TestCreateTenant_RefusedClaimFailedReclaimLeavesIDFenced (#2330): a
// rollback whose reclaim fails leaves the tombstone up, so neither a host
// role write nor a create of the id lands over what it could not reclaim.
func TestCreateTenant_RefusedClaimFailedReclaimLeavesIDFenced(t *testing.T) {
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
	if ts, err := store.Get(ctx, tombstoneKey("acme")); err != nil || ts == nil {
		t.Fatalf("tombstone after a failed reclaim: %v, want the id left fenced", err)
	}
	if hostRoleWrite(t, store, "acme", "roles/admin") {
		t.Fatal("a host role write landed on an id left fenced")
	}
	book.err = nil
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationVolume, WithBarrierAutoUnseal(true), testFirstAdmin()); err == nil {
		t.Fatal("CreateTenant landed over an id whose reclaim failed")
	}
}
