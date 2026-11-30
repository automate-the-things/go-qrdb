package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestTenantShardUnit_ExportImportRoundTrip exports a written tenant host
// shard and imports it into a tenant created for the restore: the import
// stops the target's shard, loads the stream and restarts it, so the
// target serves the exported data.
func TestTenantShardUnit_ExportImportRoundTrip(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	registerVolumeTenant(t, reg, "fresh")
	ctx := context.Background()

	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := src.KV.Put(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatalf("KV.Put %s: %v", k, err)
		}
	}

	snap, err := NewTenantShardUnit(hostReg, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if len(snap) == 0 {
		t.Fatal("ExportSnapshot returned an empty stream")
	}

	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	if err := NewTenantShardUnit(hostReg, "fresh").ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		got, err := getWhenReadable(ctx, t, dst.KV.Get, k)
		if err != nil || string(got) != "v-"+k {
			t.Fatalf("fresh KV.Get %s after import = %q, %v; want v-%s", k, got, err, k)
		}
	}
}

// TestStandaloneTenantHooks_RestoreOntoFreshTenant restores one tenant's
// shard and home records onto a node that lacks it: the production Create
// hook registers and initializes the barrier, so the import and the home
// writes meet an open barrier instead of seal.ErrSealed.
func TestStandaloneTenantHooks_RestoreOntoFreshTenant(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	if err := src.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	snap, err := NewTenantShardUnit(hostReg, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}

	hooks := StandaloneTenantHooks(reg, hostReg)
	create := []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "fresh"}}
	srcs, err := TenantShardSources(ctx, hostReg, nil, create, hooks)
	if err != nil {
		t.Fatalf("TenantShardSources(create fresh): %v", err)
	}
	if len(srcs) != 1 || !srcs[0].Created {
		t.Fatalf("sources = %+v; want the created fresh tenant", srcs)
	}
	tb, err := reg.GetTenant("fresh")
	if err != nil || tb.IsSealed() {
		t.Fatalf("fresh barrier = %v, sealed %v; want registered and unsealed", err, tb != nil && tb.IsSealed())
	}
	if err := srcs[0].Shard.ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot onto the fresh tenant: %v", err)
	}
	if err := srcs[0].Store.Set([]byte("users/a"), []byte("1")); err != nil {
		t.Fatalf("home Set on the fresh tenant: %v", err)
	}
	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, dst.KV.Get, "k"); err != nil || string(got) != "v" {
		t.Fatalf("fresh KV.Get after import = %q, %v; want v", got, err)
	}
}

// TestTenantShardUnit_UnknownTenant refuses a tenant the registry cannot
// resolve, on both directions.
func TestTenantShardUnit_UnknownTenant(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	unit := NewTenantShardUnit(hostReg, "ghost")
	var the *TenantHostError
	if _, err := unit.ExportSnapshot(ctx); !errors.As(err, &the) {
		t.Fatalf("ExportSnapshot unknown tenant = %v; want *TenantHostError", err)
	}
	if err := unit.ImportSnapshot(ctx, []byte("x")); !errors.As(err, &the) {
		t.Fatalf("ImportSnapshot unknown tenant = %v; want *TenantHostError", err)
	}
}

// TestTenantShardSources_CreatedOnlyForNewTenants marks a source Created
// only for a tenant the restore creates; an existing tenant named by the
// restore is returned as is and newTenant is not called for it.
func TestTenantShardSources_CreatedOnlyForNewTenants(t *testing.T) {
	ctx := context.Background()
	var made, discarded []string
	homes := map[string]storage.Storage{"acme": memory.NewStorage(), "beta": memory.NewStorage()}
	hooks := TenantUnitHooks{
		Home:    func(_ context.Context, id string) (storage.Storage, error) { return homes[id], nil },
		Create:  func(_ context.Context, id string) error { made = append(made, id); return nil },
		Discard: func(_ context.Context, id string) error { discarded = append(discarded, id); return nil },
	}
	create := []service.BackupUnit{
		{Kind: service.BackupUnitTenant, TenantID: "acme"},
		{Kind: service.BackupUnitTenant, TenantID: "beta"},
		{Kind: service.BackupUnitSystem},
	}
	srcs, err := TenantShardSources(ctx, nil, []string{"acme"}, create, hooks)
	if err != nil {
		t.Fatalf("TenantShardSources: %v", err)
	}
	if len(made) != 1 || made[0] != "beta" {
		t.Fatalf("Create called for %v; want [beta]", made)
	}
	got := map[string]bool{}
	for _, s := range srcs {
		if s.Shard == nil || s.Store != homes[s.Unit.TenantID] {
			t.Fatalf("source %s lacks its shard part or its home store part", s.Unit.TenantID)
		}
		if (s.Discard != nil) != s.Created {
			t.Fatalf("source %s: Discard set = %v, Created = %v; want Discard only on a created tenant", s.Unit.TenantID, s.Discard != nil, s.Created)
		}
		if s.Discard != nil {
			if err := s.Discard(ctx); err != nil {
				t.Fatalf("Discard: %v", err)
			}
		}
		got[s.Unit.TenantID] = s.Created
	}
	if len(got) != 2 || got["acme"] || !got["beta"] {
		t.Fatalf("Created by tenant = %v; want acme false, beta true", got)
	}
	if len(discarded) != 1 || discarded[0] != "beta" {
		t.Fatalf("Discard removed %v; want [beta]", discarded)
	}

	boom := errors.New("boom")
	_, err = TenantShardSources(ctx, nil, nil, create[:1], TenantUnitHooks{Create: func(context.Context, string) error { return boom }})
	if !errors.Is(err, boom) {
		t.Fatalf("TenantShardSources create failure = %v; want boom", err)
	}

	discarded = nil
	_, err = TenantShardSources(ctx, nil, nil, create[:1], TenantUnitHooks{
		Home:    func(context.Context, string) (storage.Storage, error) { return nil, boom },
		Create:  hooks.Create,
		Discard: hooks.Discard,
	})
	if !errors.Is(err, boom) || len(discarded) != 1 || discarded[0] != "acme" {
		t.Fatalf("home store failure after create = %v, discarded %v; want boom and the created tenant discarded", err, discarded)
	}
}
