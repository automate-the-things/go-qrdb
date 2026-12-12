package server

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestStandaloneTenantRestore_KeepsLeaseBindings: a tenant restore, whole or
// by database, brings back each restored key's lease binding -- the lease and
// its attachment -- so the restored lease still revokes its keys and still
// expires them.
func TestStandaloneTenantRestore_KeepsLeaseBindings(t *testing.T) {
	for _, tc := range []struct {
		name      string
		databases []string
	}{
		{name: "whole tenant"},
		{name: "database selection", databases: []string{"default"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			reg := newVolumePooledRegistry(t)
			registerVolumeTenant(t, reg, "acme")
			hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
			t.Cleanup(func() { _ = hostReg.CloseAll() })
			src, err := hostReg.Services(ctx, "acme")
			if err != nil {
				t.Fatalf("Services acme: %v", err)
			}
			prefix := string(TenantDatabasePrefix("acme")("default")[0])
			revoked, expiring := prefix+"revoked", prefix+"expiring"
			long, err := src.Lease.Grant(ctx, 600)
			if err != nil {
				t.Fatalf("Grant: %v", err)
			}
			short, err := src.Lease.Grant(ctx, 3)
			if err != nil {
				t.Fatalf("Grant: %v", err)
			}
			if _, err := src.MVCC.PutWithLease(ctx, revoked, []byte("v"), long.ID); err != nil {
				t.Fatalf("PutWithLease: %v", err)
			}
			if _, err := src.MVCC.PutWithLease(ctx, expiring, []byte("v"), short.ID); err != nil {
				t.Fatalf("PutWithLease: %v", err)
			}

			hooks := StandaloneTenantHooks(reg, hostReg)
			hooks.Databases = func(context.Context, string) ([]string, error) { return []string{"default"}, nil }
			hooks.Records = mapRecords{"acme": []byte(`{"id":"acme","barrier_auto_unseal":true}`)}
			provider := service.NewLocalUnitProvider(service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
				func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
					return TenantShardSources(ctx, hostReg, []string{"acme"}, create, hooks)
				}, "")
			unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: tc.databases}
			capture, err := provider.Capture(ctx, []service.BackupUnit{unit})
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}

			reg2 := newVolumePooledRegistry(t)
			hostReg2 := NewTenantHostRegistry(reg2, &lookupDataRootSource{registry: reg2}, volTestLogger())
			t.Cleanup(func() { _ = hostReg2.CloseAll() })
			hooks2 := StandaloneTenantHooks(reg2, hostReg2)
			hooks2.Databases = func(context.Context, string) ([]string, error) { return nil, nil }
			hooks2.Records = mapRecords{}
			target := service.NewLocalUnitProvider(service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
				func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
					return TenantShardSources(ctx, hostReg2, nil, create, hooks2)
				}, "")
			if err := target.RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
				t.Fatalf("RestoreUnit: %v", err)
			}
			dst, err := hostReg2.Services(ctx, "acme")
			if err != nil {
				t.Fatalf("Services acme on the target: %v", err)
			}
			if _, err := getWhenReadable(ctx, t, dst.KV.Get, revoked); err != nil {
				t.Fatalf("restored key: %v", err)
			}

			kv, err := dst.MVCC.GetRevision(ctx, revoked)
			if err != nil {
				t.Fatalf("GetRevision: %v", err)
			}
			if kv.LeaseID == 0 {
				t.Fatal("the restored key reports no lease")
			}
			ttl, err := dst.Lease.TimeToLive(ctx, kv.LeaseID)
			if err != nil {
				t.Fatalf("TimeToLive(%d) of the restored key's lease: %v", kv.LeaseID, err)
			}
			if !holdsKey(ttl.Keys, revoked) {
				t.Fatalf("restored lease %d holds keys %q, want %q attached", kv.LeaseID, ttl.Keys, revoked)
			}
			if err := dst.Lease.Revoke(ctx, kv.LeaseID); err != nil {
				t.Fatalf("Revoke(%d): %v", kv.LeaseID, err)
			}
			if got, err := dst.KV.Get(ctx, revoked); err == nil {
				t.Fatalf("revoking the restored lease left its key: %q", got)
			}

			deadline := time.Now().Add(30 * time.Second)
			for {
				if _, err := dst.KV.Get(ctx, expiring); err != nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the restored short lease never expired its key")
				}
				time.Sleep(200 * time.Millisecond)
			}
		})
	}
}

func holdsKey(keys [][]byte, key string) bool {
	for _, k := range keys {
		if string(k) == key {
			return true
		}
	}
	return false
}
