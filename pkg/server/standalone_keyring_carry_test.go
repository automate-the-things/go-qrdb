package server

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// sourceStrategy is the sealing strategy newVolumePooledRegistry gives a
// node: a self-managed (not auto-unseal) tenant barrier seals its root key
// under it, so it is the credential the carried keyring needs.
func sourceStrategy(t *testing.T) seal.SealingStrategy {
	t.Helper()
	s, err := seal.NewSoftwareStrategy(context.Background(), []byte("vol-host-test"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	return s
}

// selfManagedSource provisions self-managed tenant "selfm" (sealed under
// the node's own strategy, not the system barrier) and system-managed tenant
// "auto" on a source node and returns selfm's unit key.
func selfManagedSource(t *testing.T) (*service.TenantUnitKey, *ScopedUnitProvider, *isolationCatalog, *seal.BarrierRegistry) {
	t.Helper()
	ctx := context.Background()
	units, _, reg := barrierTenantNode(t)
	if _, err := reg.RegisterBarrierTenant(ctx, "selfm", false); err != nil {
		t.Fatalf("RegisterBarrierTenant selfm: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "selfm", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant selfm: %v", err)
	}
	if _, err := reg.RegisterBarrierTenant(ctx, "auto", true); err != nil {
		t.Fatalf("RegisterBarrierTenant auto: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "auto", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant auto: %v", err)
	}
	cat := &isolationCatalog{memTenantCatalog: newMemTenantCatalog(), policies: map[string]tenant.TenantIsolationPolicy{
		"selfm": tenant.TenantIsolationPolicyInherit, "auto": tenant.TenantIsolationPolicyInherit,
	}}
	units.AttachCatalog(cat)
	provider := units.Provider("")
	key, err := provider.TenantKey(ctx, "selfm")
	if err != nil || key == nil {
		t.Fatalf("self-managed tenant key = %v, %v; want its barrier", key, err)
	}
	return key, provider, cat, reg
}

// TestStandaloneTenantBackup_SelfManagedUnitCarriesItsSealedKeyring (ruling
// 1888, step 1): a self-managed tenant's unit is held under its own barrier
// and carries that barrier's sealed root-key blob. Neither the DEK wrap nor
// the keyring opens without the tenant's own passphrase; a system-managed
// tenant carries no keyring, strict or not.
func TestStandaloneTenantBackup_SelfManagedUnitCarriesItsSealedKeyring(t *testing.T) {
	ctx := context.Background()
	key, provider, cat, reg := selfManagedSource(t)
	tb, err := reg.GetTenant("selfm")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	blob, err := tb.Barrier().ExportSealedBlob(ctx)
	if err != nil || len(key.Keyring) == 0 || !bytes.Equal(key.Keyring, blob) {
		t.Fatalf("keyring = %d bytes (%v); want the barrier's sealed blob", len(key.Keyring), err)
	}
	dek := bytes.Repeat([]byte{9}, 32)
	wrapped, err := key.Wrap(dek)
	if err != nil || bytes.Contains(wrapped, dek) || bytes.Contains(key.Keyring, dek) {
		t.Fatalf("Wrap = %v; want the DEK sealed", err)
	}

	// A wiped node with its own sealing key takes the keyring: neither that
	// key nor the operator's opens it or the DEK; the strategy the tenant's
	// barrier was sealed under does.
	other, err := seal.NewSoftwareStrategy(ctx, []byte("another-node"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	dst := newVolumePooledRegistryWith(t, other)
	imported, err := dst.RegisterBarrierTenant(ctx, "selfm", false)
	if err != nil {
		t.Fatalf("RegisterBarrierTenant on the wiped node: %v", err)
	}
	if err := imported.Barrier().ImportSealedBlob(ctx, key.Keyring); err != nil {
		t.Fatalf("ImportSealedBlob: %v", err)
	}
	if !imported.IsSealed() {
		t.Fatal("the imported keyring came up unsealed")
	}
	if _, err := imported.Barrier().Decrypt(wrapped); err == nil {
		t.Fatal("the unit DEK opened on a sealed imported barrier")
	}
	if err := dst.UnsealTenant(ctx, "selfm", seal.Credentials{}); err == nil {
		t.Fatal("the keyring unsealed under the wiped node's own key")
	}
	if err := dst.UnsealTenantWithStrategy(ctx, "selfm", sourceStrategy(t), seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenantWithStrategy with the tenant's sealing strategy: %v", err)
	}
	if got, err := imported.Barrier().Decrypt(wrapped); err != nil || !bytes.Equal(got, dek) {
		t.Fatalf("DEK through the imported keyring = %v; want it back", err)
	}

	if k, err := provider.TenantKey(ctx, "auto"); err != nil || k != nil {
		t.Fatalf("system-managed tenant key = %v, %v; want the operator's", k, err)
	}
	cat.policies["auto"] = tenant.TenantIsolationPolicyStrict
	k, err := provider.TenantKey(ctx, "auto")
	if err != nil || k == nil || len(k.Keyring) != 0 {
		t.Fatalf("strict system-managed tenant key = %+v, %v; want its barrier and no keyring", k, err)
	}
}

// TestStandaloneTenantHooks_CreateImportsTheCarriedKeyringSealed (ruling
// 1888, step 2): on a wiped target, a unit carrying a keyring registers the
// tenant's barrier self-managed and imports the keyring, never
// initializing it (its blob is the carried one); the barrier stays sealed until the strategy it was
// sealed under unseals it, and discard leaves nothing behind. A system-managed
// record with a keyring is refused.
func TestStandaloneTenantHooks_CreateImportsTheCarriedKeyringSealed(t *testing.T) {
	ctx := context.Background()
	key, _, _, _ := selfManagedSource(t)
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hooks := StandaloneTenantHooks(reg, hostReg)

	for name, rec := range map[string][]byte{"record": []byte(`{"id":"selfm"}`), "no record": nil} {
		t.Run(name, func(t *testing.T) {
			u := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "selfm", Record: rec, Keyring: key.Keyring}
			srcs, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{u}, hooks)
			if err != nil || len(srcs) != 1 || !srcs[0].Created {
				t.Fatalf("restore of a self-managed unit with its keyring = %v; want the tenant created", err)
			}
			tb, err := reg.GetTenant("selfm")
			if err != nil || !tb.IsSealed() {
				t.Fatalf("imported barrier = %v; want registered and sealed", err)
			}
			if blob, err := tb.Barrier().ExportSealedBlob(ctx); err != nil || !bytes.Equal(blob, key.Keyring) {
				t.Fatalf("imported blob differs from the carried keyring (%v)", err)
			}
			if err := reg.UnsealTenantWithStrategy(ctx, "selfm", sourceStrategy(t), seal.Credentials{}); err != nil {
				t.Fatalf("UnsealTenantWithStrategy with the tenant's sealing strategy: %v", err)
			}
			if err := srcs[0].Discard(ctx); err != nil {
				t.Fatalf("Discard: %v", err)
			}
			if _, err := reg.GetTenant("selfm"); err == nil {
				t.Fatal("the discarded tenant is still registered")
			}
			if roots, _ := reg.TenantDataRootCandidates(ctx, "selfm"); len(roots) != 0 {
				t.Fatalf("the discarded tenant keeps data roots %v", roots)
			}
		})
	}

	auto := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "selfm", Record: []byte(`{"id":"selfm","barrier_auto_unseal":true}`), Keyring: key.Keyring}
	var unknown *TenantPostureUnknownError
	if _, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{auto}, hooks); !errors.As(err, &unknown) {
		t.Fatalf("system-managed record with a keyring = %v; want TenantPostureUnknownError", err)
	}
	if _, err := reg.GetTenant("selfm"); err == nil {
		t.Fatal("a refused restore left the tenant registered")
	}
}

// TestStandaloneUnits_RestoreImportsTheKeyringThenRefusesWhileSealed: the
// restore path on a wiped node registers the barrier and imports the
// carried keyring before the unit's key is looked up; the barrier stays
// sealed (no credential reaches a restore yet), so the restore refuses with
// BackupTenantKeyUnavailableError and discards the registration. A node
// that holds the tenant's barrier imports nothing.
func TestStandaloneUnits_RestoreImportsTheKeyringThenRefusesWhileSealed(t *testing.T) {
	ctx := context.Background()
	key, provider, _, _ := selfManagedSource(t)
	u := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "selfm", Keyring: key.Keyring}
	if err := provider.ImportTenantKeyring(ctx, u); err != nil {
		t.Fatalf("ImportTenantKeyring on the node holding the barrier = %v; want nothing done", err)
	}

	dst, _, dstReg := barrierTenantNode(t)
	dst.AttachCatalog(newMemTenantCatalog())
	err := dst.Provider("").ImportTenantKeyring(ctx, u)
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || !errors.Is(err, ErrTenantKeyringSealed) {
		t.Fatalf("ImportTenantKeyring on a wiped node = %v; want refused as sealed", err)
	}
	if _, err := dstReg.GetTenant("selfm"); err == nil {
		t.Fatal("the refused restore left the tenant registered")
	}
	if roots, _ := dstReg.TenantDataRootCandidates(ctx, "selfm"); len(roots) != 0 {
		t.Fatalf("the refused restore left data roots %v", roots)
	}
}
