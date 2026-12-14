package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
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

// recoveryHolders is a CeremonyDistributor that enrols r1..r3 as recovery
// holders and discards the shares: the capture tests need the recovery
// wrap on the barrier, not the shares.
type recoveryHolders struct{}

func (recoveryHolders) PrepareRoster(_ context.Context, domain seal.QuorumDomain, threshold int, policy seal.FactorPolicy, _ []string) (*seal.HolderRoster, error) {
	r := seal.NewHolderRoster(domain, policy, threshold)
	r.Distribution = "prepared"
	for i, h := range []string{"r1", "r2", "r3"} {
		r.Holders = append(r.Holders, seal.RosterHolder{
			Username: h, Role: seal.RoleCustodian, ShareIndex: i + 1,
			CertThumbprint: "cert-" + h, Designated: "mtls",
			Factors: []seal.RosterFactor{{Name: "mtls", EnrollmentID: "mtls:" + h, PublicKey: []byte("pk-" + h)}},
		})
	}
	r.Total = len(r.Holders)
	return r, nil
}

func (recoveryHolders) Distribute(_ context.Context, _ *secure.Buffer, roster *seal.HolderRoster, _ []byte) (int, error) {
	return roster.Total, nil
}

func (recoveryHolders) Committed(context.Context, *seal.HolderRoster, []string) error { return nil }

// TestStandaloneTenantBackup_SystemManagedWithRecoveryKeysCarriesTheRecoveryKeyring:
// a system-managed tenant whose barrier has recovery keys is held under its
// own barrier and carries the recovery keyring, which holds no wrap under
// the system barrier and opens on no node by the node's key alone; without
// recovery keys it keeps the operator's key and carries nothing (plan 1777
// F18, option (b)).
func TestStandaloneTenantBackup_SystemManagedWithRecoveryKeysCarriesTheRecoveryKeyring(t *testing.T) {
	ctx := context.Background()
	_, provider, _, reg := selfManagedSource(t)
	if k, err := provider.TenantKey(ctx, "auto"); err != nil || k != nil {
		t.Fatalf("system-managed tenant without recovery keys = %+v, %v; want the operator's key", k, err)
	}
	tb, err := reg.GetTenant("auto")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	tb.Barrier().SetCeremonyDistributor(recoveryHolders{})
	if _, err := tb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	key, err := provider.TenantKey(ctx, "auto")
	if err != nil || key == nil || len(key.Keyring) == 0 {
		t.Fatalf("system-managed tenant with recovery keys = %+v, %v; want its barrier and a keyring", key, err)
	}
	if !seal.IsRecoveryKeyring(key.Keyring) {
		t.Fatal("the carried keyring is not a recovery keyring")
	}
	sealedBlob, err := tb.Barrier().ExportSealedBlob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var sealed seal.SealedRootKey
	if err := json.Unmarshal(sealedBlob, &sealed); err != nil || len(sealed.Ciphertext) == 0 {
		t.Fatalf("sealed record: %v", err)
	}
	enc, _ := json.Marshal(sealed.Ciphertext)
	if bytes.Contains(key.Keyring, sealed.Ciphertext) || bytes.Contains(key.Keyring, enc[1:len(enc)-1]) {
		t.Fatal("the keyring carries the system barrier's wrap of the root key")
	}
	dek := bytes.Repeat([]byte{7}, 32)
	wrapped, err := key.Wrap(dek)
	if err != nil || bytes.Contains(wrapped, dek) {
		t.Fatalf("Wrap = %v; want the DEK sealed", err)
	}

	// A wiped node takes the keyring sealed: its own system key does not
	// open it, so neither the barrier nor the DEK comes up without the
	// recovery holders.
	other, err := seal.NewSoftwareStrategy(ctx, []byte("another-node"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	dst := newVolumePooledRegistryWith(t, other)
	imported, err := dst.RegisterBarrierTenant(ctx, "auto", true)
	if err != nil {
		t.Fatalf("RegisterBarrierTenant on the wiped node: %v", err)
	}
	if err := imported.Barrier().ImportRecoveryKeyring(ctx, key.Keyring); err != nil {
		t.Fatalf("ImportRecoveryKeyring: %v", err)
	}
	if !imported.IsSealed() {
		t.Fatal("the imported recovery keyring came up unsealed")
	}
	if err := dst.UnsealTenant(ctx, "auto", seal.Credentials{}); err == nil {
		t.Fatal("the recovery keyring unsealed under the wiped node's own key")
	}
	if _, err := imported.Barrier().Decrypt(wrapped); err == nil {
		t.Fatal("the unit DEK opened on a sealed imported barrier")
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

// isolationCatalog is a tenant catalog that also resolves isolation, as the
// standalone tenant service does.
type isolationCatalog struct {
	*memTenantCatalog
	floor    tenant.ClusterIsolationPolicy
	policies map[string]tenant.TenantIsolationPolicy
}

func (c *isolationCatalog) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	p, ok := c.policies[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id, IsolationPolicy: p}, nil
}

func (c *isolationCatalog) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return c.floor, nil
}

// TestStandaloneTenantBackup_StrictTenantKeyIsItsBarrier: a strict tenant's
// backup unit key is its own tenant barrier (DS-11434). A tenant that is not
// strict, or that the node does not hold, has none; a strict tenant whose
// barrier is sealed or absent refuses with the typed error.
func TestStandaloneTenantBackup_StrictTenantKeyIsItsBarrier(t *testing.T) {
	ctx := context.Background()
	units, _, reg := barrierTenantNode(t)
	for _, id := range []string{"acme", "globex"} {
		if _, err := reg.RegisterBarrierTenant(ctx, id, true); err != nil {
			t.Fatalf("RegisterBarrierTenant %s: %v", id, err)
		}
		if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant %s: %v", id, err)
		}
	}
	cat := &isolationCatalog{
		memTenantCatalog: newMemTenantCatalog(),
		policies: map[string]tenant.TenantIsolationPolicy{
			"acme":   tenant.TenantIsolationPolicyStrict,
			"globex": tenant.TenantIsolationPolicyInherit,
			"orphan": tenant.TenantIsolationPolicyStrict,
		},
	}
	units.AttachCatalog(cat)
	provider := units.Provider("")

	key, err := provider.TenantKey(ctx, "acme")
	if err != nil || key == nil {
		t.Fatalf("strict tenant key = %v, %v; want its barrier", key, err)
	}
	if !strings.HasPrefix(key.KeyID, "acme/") {
		t.Fatalf("KeyID = %q, want it to name the tenant", key.KeyID)
	}
	dek := bytes.Repeat([]byte{7}, 32)
	wrapped, err := key.Wrap(dek)
	if err != nil || bytes.Contains(wrapped, dek) {
		t.Fatalf("Wrap = %x, %v; want the DEK sealed", wrapped, err)
	}
	if got, err := key.Unwrap(wrapped); err != nil || !bytes.Equal(got, dek) {
		t.Fatalf("Unwrap = %x, %v; want the DEK back", got, err)
	}
	// Another tenant's barrier does not open it.
	cat.floor = tenant.ClusterIsolationPolicyStrict
	other, err := provider.TenantKey(ctx, "globex")
	if err != nil || other == nil {
		t.Fatalf("strict-floor tenant key = %v, %v; want its barrier", other, err)
	}
	if _, err := other.Unwrap(wrapped); err == nil {
		t.Fatal("globex's barrier opened acme's unit DEK")
	}
	cat.floor = ""

	for _, id := range []string{"globex", "ghost"} {
		if k, err := provider.TenantKey(ctx, id); err != nil || k != nil {
			t.Fatalf("%s key = %v, %v; want none", id, k, err)
		}
	}
	var unavailable *service.BackupTenantKeyUnavailableError
	if _, err := provider.TenantKey(ctx, "orphan"); !errors.As(err, &unavailable) {
		t.Fatalf("strict tenant with no barrier = %v, want *BackupTenantKeyUnavailableError", err)
	}
	if err := reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := provider.TenantKey(ctx, "acme"); !errors.As(err, &unavailable) || unavailable.TenantID != "acme" {
		t.Fatalf("sealed strict tenant = %v, want *BackupTenantKeyUnavailableError", err)
	}
}

// failingIsolationCatalog is a tenant catalog that also resolves isolation.
type failingIsolationCatalog struct {
	mapRecords
	info     *tenant.TenantInfo
	getErr   error
	floor    tenant.ClusterIsolationPolicy
	floorErr error
}

func (c failingIsolationCatalog) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return c.info, c.getErr
}

func (c failingIsolationCatalog) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return c.floor, c.floorErr
}

func TestStandaloneUnits_TenantKeyLookupFailures(t *testing.T) {
	ctx := context.Background()
	lookupErr := errors.New("catalog unreadable")
	floorErr := errors.New("cluster policy unreadable")
	acme := &tenant.TenantInfo{ID: "acme"}
	for name, tc := range map[string]struct {
		cat     failingIsolationCatalog
		wantErr error
	}{
		"tenant lookup fails": {cat: failingIsolationCatalog{getErr: lookupErr}, wantErr: lookupErr},
		"cluster floor fails": {cat: failingIsolationCatalog{info: acme, floorErr: floorErr}, wantErr: floorErr},
	} {
		units := NewStandaloneUnits(nil)
		units.AttachCatalog(tc.cat)
		key, err := units.TenantKey(ctx, "acme")
		if !errors.Is(err, tc.wantErr) || key != nil {
			t.Fatalf("%s: TenantKey = %v, %v; want no key and %v", name, key, err, tc.wantErr)
		}
	}
}

func TestStandaloneUnits_TenantKeyNoneForANonStrictOrMissingTenant(t *testing.T) {
	ctx := context.Background()
	for name, cat := range map[string]failingIsolationCatalog{
		"no record":        {},
		"no strict policy": {info: &tenant.TenantInfo{ID: "acme"}},
	} {
		units := NewStandaloneUnits(nil)
		units.AttachCatalog(cat)
		if key, err := units.TenantKey(ctx, "acme"); err != nil || key != nil {
			t.Fatalf("%s: TenantKey = %v, %v; want no key and no error", name, key, err)
		}
	}
}

func TestStandaloneUnits_StrictTenantKeyNeedsTheBarrierRegistry(t *testing.T) {
	units := NewStandaloneUnits(nil)
	units.AttachCatalog(failingIsolationCatalog{info: &tenant.TenantInfo{ID: "acme"}, floor: tenant.ClusterIsolationPolicyStrict})
	key, err := units.TenantKey(context.Background(), "acme")
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || unavailable.TenantID != "acme" || key != nil {
		t.Fatalf("strict TenantKey without barriers = %v, %v; want *BackupTenantKeyUnavailableError for acme", key, err)
	}
}

func TestStandaloneUnits_StrictTenantKeyRefusesTheNoneStrategy(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	if _, err := reg.RegisterTenantPooledWithStrategy(ctx, "acme", seal.NewNoneStrategy()); err != nil {
		t.Fatalf("RegisterTenantPooledWithStrategy: %v", err)
	}
	if err := reg.InitializeTenantWithStrategy(ctx, "acme", seal.NewNoneStrategy(), seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenantWithStrategy: %v", err)
	}
	units := NewStandaloneUnits(nil)
	units.AttachTenants(reg, nil)
	units.AttachCatalog(failingIsolationCatalog{info: &tenant.TenantInfo{ID: "acme"}, floor: tenant.ClusterIsolationPolicyStrict})
	key, err := units.TenantKey(ctx, "acme")
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || key != nil {
		t.Fatalf("strict TenantKey over a none-strategy barrier = %v, %v; want *BackupTenantKeyUnavailableError", key, err)
	}
	// A tenant that is not strict keeps the operator's key.
	units.AttachCatalog(failingIsolationCatalog{info: &tenant.TenantInfo{ID: "acme"}})
	if key, err := units.TenantKey(ctx, "acme"); err != nil || key != nil {
		t.Fatalf("non-strict TenantKey over a none-strategy barrier = %v, %v; want the operator's key", key, err)
	}
}
