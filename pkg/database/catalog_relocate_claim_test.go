package database

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

func newSealableCatalog(t *testing.T) (*KVCatalog, *kvstore.MemoryKVStore, kvstore.KVStore, *sealableHomes) {
	t.Helper()
	home := kvstore.NewMemoryKVStore()
	homes := &sealableHomes{
		isolatedHomes: isolatedHomes{homes: map[string]kvstore.KVStore{"iso": home}},
		sealed:        map[string]bool{},
	}
	cat, system := newTestCatalog(t, homes)
	return cat, system, home, homes
}

func sealedRootDirs(t *testing.T, cat *KVCatalog) []string {
	t.Helper()
	roots, err := cat.ListRoots(context.Background())
	if err != nil {
		t.Fatalf("ListRoots: %v", err)
	}
	var dirs []string
	for _, r := range roots {
		dirs = append(dirs, r.DataDir)
	}
	return dirs
}

func moveTo(dir string) func(*DatabaseMeta) error {
	return func(rec *DatabaseMeta) error {
		rec.DataDir = dir
		return nil
	}
}

// TestKVCatalog_RelocationMovesTheRootClaim pins that relocating an
// isolated tenant's database moves its root claim: once the tenant seals,
// the root listing names the new directory and no longer the old one.
func TestKVCatalog_RelocationMovesTheRootClaim(t *testing.T) {
	ctx := context.Background()
	cat, _, _, homes := newSealableCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := cat.Update(ctx, "iso", "app", "i1", moveTo("/new/app")); err != nil {
		t.Fatalf("Update: %v", err)
	}
	homes.sealed["iso"] = true
	if dirs := sealedRootDirs(t, cat); len(dirs) != 1 || dirs[0] != "/new/app" {
		t.Fatalf("sealed roots = %v, want [/new/app]", dirs)
	}
}

// TestKVCatalog_RelocationOfAnUnindexedTenantClaimsTheNewRoot pins that a
// tenant whose records predate claims is indexed by the update, and the
// claim it leaves names the relocated root.
func TestKVCatalog_RelocationOfAnUnindexedTenantClaimsTheNewRoot(t *testing.T) {
	ctx := context.Background()
	cat, system, home, homes := newSealableCatalog(t)
	putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"})
	putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: "other", Incarnation: "i2", Backend: BackendMemory, DataDir: "/old/other"})
	if err := cat.Update(ctx, "iso", "app", "i1", moveTo("/new/app")); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if !claimExists(t, system, "iso", "i2", "other") {
		t.Fatal("the update did not index the tenant's other record")
	}
	homes.sealed["iso"] = true
	dirs := sealedRootDirs(t, cat)
	if len(dirs) != 2 || !containsDir(dirs, "/new/app") || !containsDir(dirs, "/old/other") || containsDir(dirs, "/old/app") {
		t.Fatalf("sealed roots = %v, want /new/app and /old/other", dirs)
	}
}

// TestKVCatalog_UpdateWithoutAClaimedChangeLeavesTheClaim pins that an
// update touching no claimed field does not rewrite the claim.
func TestKVCatalog_UpdateWithoutAClaimedChangeLeavesTheClaim(t *testing.T) {
	ctx := context.Background()
	cat, system, _, _ := newSealableCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	before, err := system.Get(ctx, rootClaimKey("iso", "i1", "app"))
	if err != nil || before == nil {
		t.Fatalf("claim after create = %q, %v", before, err)
	}
	if err := cat.Update(ctx, "iso", "app", "i1", func(rec *DatabaseMeta) error { rec.Dropping = true; return nil }); err != nil {
		t.Fatalf("Update: %v", err)
	}
	after, err := system.Get(ctx, rootClaimKey("iso", "i1", "app"))
	if err != nil || string(after) != string(before) {
		t.Fatalf("claim after a non-root update = %q, %v; want it unchanged", after, err)
	}
}

// TestKVCatalog_RelocationClaimWriteFailureLeavesTheRecord pins that a
// claim that cannot be moved refuses the update: the record keeps its
// old root, so the claim still covers it.
func TestKVCatalog_RelocationClaimWriteFailureLeavesTheRecord(t *testing.T) {
	ctx := context.Background()
	cat, system, home, _ := newFaultCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	boom := errors.New("system store down")
	system.failOn("Put", RootClaimKeyPrefix, boom)
	err := cat.Update(ctx, "iso", "app", "i1", moveTo("/new/app"))
	var we *CatalogWriteError
	if !errors.Is(err, boom) || !errors.As(err, &we) {
		t.Fatalf("Update err = %v, want a *CatalogWriteError wrapping %v", err, boom)
	}
	system.failOn("", "", nil)
	got, err := scanCatalog(ctx, home.MemoryKVStore, CatalogKeyPrefix+"iso/")
	if err != nil || len(got) != 1 || got[0].DataDir != "/old/app" {
		t.Fatalf("record after the refused update = %+v, %v; want DataDir /old/app", got, err)
	}
}

// TestKVCatalog_RelocationLosingTheRaceRestoresTheClaim pins that an
// update whose record swap loses to a concurrent writer puts the claim
// back before it tries again.
func TestKVCatalog_RelocationLosingTheRaceRestoresTheClaim(t *testing.T) {
	ctx := context.Background()
	cat, system, home, _ := newSealableCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	claimKey := rootClaimKey("iso", "i1", "app")
	before, err := system.Get(ctx, claimKey)
	if err != nil || before == nil {
		t.Fatalf("claim after create = %q, %v", before, err)
	}
	stop := errors.New("second attempt stopped")
	calls := 0
	err = cat.Update(ctx, "iso", "app", "i1", func(rec *DatabaseMeta) error {
		calls++
		if calls > 1 {
			return stop
		}
		// A concurrent writer changes a field no claim carries.
		changed := *rec
		changed.Dropping = true
		putRecord(t, home, changed)
		rec.DataDir = "/new/app"
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("Update err = %v, want %v", err, stop)
	}
	after, err := system.Get(ctx, claimKey)
	if err != nil || string(after) != string(before) {
		t.Fatalf("claim after the lost swap = %q, %v; want it restored to %q", after, err, before)
	}
}

// newSealableFaultCatalog is newSealableCatalog over a home store whose
// writes can be failed.
func newSealableFaultCatalog(t *testing.T) (*KVCatalog, *kvstore.MemoryKVStore, *faultStore, *sealableHomes) {
	t.Helper()
	home := newFaultStore()
	homes := &sealableHomes{
		isolatedHomes: isolatedHomes{homes: map[string]kvstore.KVStore{"iso": home}},
		sealed:        map[string]bool{},
	}
	cat, system := newTestCatalog(t, homes)
	return cat, system, home, homes
}

// TestKVCatalog_RelocationOfUnknownOutcomeClaimsBothRoots pins D3 across a
// relocation whose record swap returns an error: the record may hold either
// root, so the claim keeps both reserved -- a sealed tenant's root listing
// names the old root the record still holds -- until a later update of the
// record settles the claim to the root the record holds, even an update
// that changes no root.
func TestKVCatalog_RelocationOfUnknownOutcomeClaimsBothRoots(t *testing.T) {
	ctx := context.Background()
	cat, _, home, homes := newSealableFaultCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	boom := errors.New("swap outcome unknown")
	home.failOn("CompareAndSwap", CatalogKeyPrefix, boom)
	if err := cat.Update(ctx, "iso", "app", "i1", moveTo("/new/app")); !errors.Is(err, boom) {
		t.Fatalf("Update err = %v, want %v", err, boom)
	}
	home.failOn("", "", nil)
	homes.sealed["iso"] = true
	if dirs := sealedRootDirs(t, cat); !containsDir(dirs, "/old/app") || !containsDir(dirs, "/new/app") {
		t.Fatalf("sealed roots after an update of unknown outcome = %v, want /old/app and /new/app", dirs)
	}
	homes.sealed["iso"] = false
	// A later update that moves no root settles the claim to the root
	// the record holds: the swap above did not commit.
	if err := cat.Update(ctx, "iso", "app", "i1", func(rec *DatabaseMeta) error { rec.Dropping = true; return nil }); err != nil {
		t.Fatalf("settling Update: %v", err)
	}
	homes.sealed["iso"] = true
	if dirs := sealedRootDirs(t, cat); len(dirs) != 1 || dirs[0] != "/old/app" {
		t.Fatalf("sealed roots after the settling update = %v, want [/old/app]", dirs)
	}
}

// TestKVCatalog_ReadOfTheTenantSettlesAClaimAMoveLeft pins that the next
// listing of every tenant's records (ListAll) settles the claim an update of
// unknown outcome left: the record's root alone stays claimed.
func TestKVCatalog_ReadOfTheTenantSettlesAClaimAMoveLeft(t *testing.T) {
	ctx := context.Background()
	cat, _, home, homes := newSealableFaultCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	boom := errors.New("swap outcome unknown")
	home.failOn("CompareAndSwap", CatalogKeyPrefix, boom)
	if err := cat.Update(ctx, "iso", "app", "i1", moveTo("/new/app")); !errors.Is(err, boom) {
		t.Fatalf("Update err = %v, want %v", err, boom)
	}
	home.failOn("", "", nil)
	if _, err := cat.ListAll(ctx); err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	homes.sealed["iso"] = true
	if dirs := sealedRootDirs(t, cat); len(dirs) != 1 || dirs[0] != "/old/app" {
		t.Fatalf("sealed roots after the read = %v, want [/old/app]", dirs)
	}
}

// TestKVCatalog_RelocationSettlesTheClaimToTheNewRoot pins that a
// relocation that commits leaves its claim naming the new root alone.
func TestKVCatalog_RelocationSettlesTheClaimToTheNewRoot(t *testing.T) {
	ctx := context.Background()
	cat, system, _, _ := newSealableCatalog(t)
	if err := cat.Create(ctx, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := cat.Update(ctx, "iso", "app", "i1", moveTo("/new/app")); err != nil {
		t.Fatalf("Update: %v", err)
	}
	data, err := system.Get(ctx, rootClaimKey("iso", "i1", "app"))
	if err != nil {
		t.Fatal(err)
	}
	claim, err := decodeRootClaim("claim", data)
	if err != nil {
		t.Fatal(err)
	}
	if claim.Prior != nil || claim.DataDir != "/new/app" {
		t.Fatalf("claim after the relocation = %+v, want /new/app alone", claim)
	}
}

func containsDir(dirs []string, dir string) bool {
	for _, d := range dirs {
		if d == dir {
			return true
		}
	}
	return false
}
