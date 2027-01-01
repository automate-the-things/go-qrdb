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
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// The two records a cluster keeps about tenant acme outside its keyspace.
var (
	acmePinKey    = barrierinit.AnchorPrefix + string(clusterseal.TenantBarrier("acme"))
	acmePolicyKey = placementpolicy.Prefix + "acme"
)

// hookedRecordKV is a system store whose reads and guarded writes of one key
// can fail, and whose guarded write of it can let another write land first.
type hookedRecordKV struct {
	barrierinit.KV
	key            string
	getErr, putErr error
	// beforePut runs once, before the first guarded write of key.
	beforePut func(barrierinit.KV)
}

func (k *hookedRecordKV) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if key == k.key && k.getErr != nil {
		return nil, false, k.getErr
	}
	return k.KV.Get(ctx, key)
}

func (k *hookedRecordKV) PutIf(ctx context.Context, key string, expected, value []byte) (bool, error) {
	if key == k.key {
		if k.putErr != nil {
			return false, k.putErr
		}
		if hook := k.beforePut; hook != nil {
			k.beforePut = nil
			hook(k.KV)
		}
	}
	return k.KV.PutIf(ctx, key, expected, value)
}

// emptyKeyspace is a keyspace reclaimer with nothing to delete, or err.
type emptyKeyspace struct{ err error }

func (e emptyKeyspace) ReclaimTenantKeyspace(context.Context, string) error { return e.err }

// ownedDatabases is a tenant.DatabaseLister over fixed names.
type ownedDatabases []string

func (o ownedDatabases) TenantDatabases(context.Context, string) ([]string, error) { return o, nil }

// newReclaimedTenants is a standalone node's barrier init records, behind a
// store whose faults the test sets, and a tenant service that deletes through
// the node's tenant reclaimer.
func newReclaimedTenants(t *testing.T) (*BarrierInit, *hookedRecordKV, *tenant.TenantService) {
	t.Helper()
	host := newStandaloneHost()
	t.Cleanup(func() { _ = host.Close() })
	bi := newBarrierInit(service.NewKVService(host, 0), clocktest.NewAt(platformNow))
	kv := &hookedRecordKV{KV: bi.KV}
	bi.KV = kv
	registry, _, _ := sealtest.PooledRegistry(t, sealtest.UnsealedBarrier(t))
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), registry, slog.New(slog.DiscardHandler),
		buildTenantServiceOpts(Infra{Host: host})...)
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	svc.SetKeyspaceReclaimer((&Node{BarrierInit: bi}).tenantReclaimer(emptyKeyspace{}))
	return bi, kv, svc
}

// createAcme pins admin as tenant acme's first admin, records a placement
// policy for it and creates it, in a create's order.
func createAcme(t *testing.T, bi *BarrierInit, svc *tenant.TenantService, admin string) {
	t.Helper()
	ctx := context.Background()
	if err := bi.Anchors.PinFirstAdmin(ctx, clusterseal.TenantBarrier("acme"), admin); err != nil {
		t.Fatalf("PinFirstAdmin(%s): %v", admin, err)
	}
	if stored, err := bi.KV.PutIf(ctx, acmePolicyKey, nil, []byte(admin+"'s policy")); err != nil || !stored {
		t.Fatalf("record %s's policy = %v, %v; want it stored", admin, stored, err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", "", tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant for %s: %v", admin, err)
	}
}

// requireRecords fails unless acme's pin and policy record are both held, or
// both released.
func requireRecords(t *testing.T, kv barrierinit.KV, held bool) {
	t.Helper()
	for _, key := range []string{acmePinKey, acmePolicyKey} {
		raw, _, err := kv.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		if got := len(raw) > 0; got != held {
			t.Errorf("%s holds %q; want held %v", key, raw, held)
		}
	}
}

// A tenant whose create was undone is created again under the same id with
// another first admin and another placement policy.
func TestTenantReclaimer_IDCreatedAgainWithAnotherFirstAdmin(t *testing.T) {
	bi, kv, svc := newReclaimedTenants(t)
	ctx := context.Background()
	createAcme(t, bi, svc, "first")
	if err := svc.UndoCreateTenant(ctx, "acme"); err != nil {
		t.Fatalf("UndoCreateTenant: %v", err)
	}
	requireRecords(t, kv, false)

	createAcme(t, bi, svc, "second")
	if got, err := bi.TenantFirstAdmin(ctx, "acme"); err != nil || got != "second" {
		t.Fatalf("first admin = %q, %v; want second", got, err)
	}
}

// An operator's delete releases the same records, and issuing it again
// succeeds.
func TestTenantReclaimer_DeleteReleasesTheTenantsRecords(t *testing.T) {
	bi, kv, svc := newReclaimedTenants(t)
	createAcme(t, bi, svc, "first")
	for range 2 {
		if err := svc.DeleteTenant(context.Background(), "acme"); err != nil {
			t.Fatalf("DeleteTenant: %v", err)
		}
		requireRecords(t, kv, false)
	}
}

// A delete that is refused leaves the tenant, its pin and its policy.
func TestTenantReclaimer_RefusedDeleteKeepsTheRecords(t *testing.T) {
	bi, kv, svc := newReclaimedTenants(t)
	svc.SetDatabaseLister(ownedDatabases{"orders"})
	createAcme(t, bi, svc, "first")
	var owns *tenant.TenantHasDatabasesError
	if err := svc.DeleteTenant(context.Background(), "acme"); !errors.As(err, &owns) {
		t.Fatalf("DeleteTenant = %v, want *tenant.TenantHasDatabasesError", err)
	}
	requireRecords(t, kv, true)
}

// A record that cannot be read or released fails the delete, and the id
// cannot be created again until a delete issued again has released it.
func TestTenantReclaimer_FailedReleaseIsRetriedByTheDelete(t *testing.T) {
	down := errors.New("store down")
	for name, fault := range map[string]hookedRecordKV{
		"pin not read":        {key: acmePinKey, getErr: down},
		"pin not released":    {key: acmePinKey, putErr: down},
		"policy not read":     {key: acmePolicyKey, getErr: down},
		"policy not released": {key: acmePolicyKey, putErr: down},
	} {
		t.Run(name, func(t *testing.T) {
			bi, kv, svc := newReclaimedTenants(t)
			ctx := context.Background()
			createAcme(t, bi, svc, "first")

			kv.key, kv.getErr, kv.putErr = fault.key, fault.getErr, fault.putErr
			err := svc.UndoCreateTenant(ctx, "acme")
			var teardown *tenant.TeardownError
			var release *tenantRecordReleaseError
			if !errors.As(err, &teardown) || !errors.As(err, &release) || release.key != fault.key || !errors.Is(err, down) {
				t.Fatalf("UndoCreateTenant = %v; want a teardown error naming %s", err, fault.key)
			}
			if _, err := svc.CreateTenant(ctx, "acme", "Acme", "", tenanttest.FirstAdmin()); err == nil {
				t.Fatal("the id was created again while its old records were held")
			}

			kv.key, kv.getErr, kv.putErr = "", nil, nil
			if err := svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant issued again: %v", err)
			}
			requireRecords(t, kv, false)
			// The node acknowledges the finished cleanup, as its watch does.
			if err := svc.ReconcileUndone(ctx, "acme"); err != nil {
				t.Fatalf("ReconcileUndone: %v", err)
			}
			createAcme(t, bi, svc, "second")
		})
	}
}

// A guarded release that finds another value succeeds only when the record
// was released meanwhile.
func TestTenantReclaimer_LostRelease(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		rival []byte
		want  error
	}{
		"released by another pass": {},
		"written meanwhile":        {rival: []byte("rival"), want: errTenantRecordChanged},
	} {
		t.Run(name, func(t *testing.T) {
			bi, kv, svc := newReclaimedTenants(t)
			createAcme(t, bi, svc, "first")
			kv.key = acmePinKey
			kv.beforePut = func(inner barrierinit.KV) {
				raw, _, err := inner.Get(ctx, acmePinKey)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				if stored, err := inner.PutIf(ctx, acmePinKey, raw, tc.rival); err != nil || !stored {
					t.Fatalf("rival write = %v, %v; want it stored", stored, err)
				}
			}
			if err := svc.UndoCreateTenant(ctx, "acme"); !errors.Is(err, tc.want) {
				t.Fatalf("UndoCreateTenant = %v, want %v", err, tc.want)
			}
		})
	}
}

// The tenant's records are kept while its keyspace is not reclaimed, and a
// node that keeps no such records deletes the keyspace alone.
func TestTenantReclaimer_KeyspaceFirst(t *testing.T) {
	ctx := context.Background()
	bi, kv, svc := newReclaimedTenants(t)
	createAcme(t, bi, svc, "first")
	failed := emptyKeyspace{err: errors.New("keyspace not reclaimed")}
	if err := (&Node{BarrierInit: bi}).tenantReclaimer(failed).ReclaimTenantKeyspace(ctx, "acme"); !errors.Is(err, failed.err) {
		t.Fatalf("ReclaimTenantKeyspace = %v, want the keyspace's error", err)
	}
	requireRecords(t, kv, true)

	if got := (&Node{}).tenantReclaimer(failed); got != tenant.KeyspaceReclaimer(failed) {
		t.Fatalf("tenantReclaimer without barrier init = %T, want the keyspace's own", got)
	}
}
