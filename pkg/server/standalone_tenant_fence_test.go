package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestStandaloneTenantBackup_FenceReleasedAtThePin: a tenant capture, whole
// or by database, releases its write fence once the tenant shard's point is
// pinned and streams the export after. A write made as the fence is
// released -- before the export streams -- succeeds and is not in the
// backup; every write before it is.
func TestStandaloneTenantBackup_FenceReleasedAtThePin(t *testing.T) {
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
			before, after := prefix+"before", prefix+"after"
			if err := src.MVCC.Put(ctx, before, []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}

			var wroteErr error
			wrote := false
			fence := service.BackupFenceFunc(func(context.Context) (func(), error) {
				return func() {
					wroteErr = src.MVCC.Put(ctx, after, []byte("v"))
					wrote = true
				}, nil
			})
			hooks := StandaloneTenantHooks(reg, hostReg)
			hooks.Databases = func(context.Context, string) ([]string, error) { return []string{"default"}, nil }
			hooks.Records = mapRecords{"acme": []byte(`{"id":"acme","barrier_auto_unseal":true}`)}
			provider := service.NewLocalUnitProvider(fence, func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
				return TenantShardSources(ctx, hostReg, []string{"acme"}, create, hooks)
			}, "")
			unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: tc.databases}
			capture, err := provider.Capture(ctx, []service.BackupUnit{unit})
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}
			if !wrote || wroteErr != nil {
				t.Fatalf("the write at the fence's release: wrote %v, %v", wrote, wroteErr)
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
			if _, err := getWhenReadable(ctx, t, dst.KV.Get, before); err != nil {
				t.Fatalf("the write before the capture is missing: %v", err)
			}
			if got, err := dst.KV.Get(ctx, after); err == nil {
				t.Fatalf("the write after the capture's point is in the backup: %q", got)
			}
		})
	}
}
