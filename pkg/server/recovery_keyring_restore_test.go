package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recoveryKeyringSource returns the recovery keyring a system-managed tenant
// "auto" with recovery keys carries (plan 1777 F18, option (b)).
func recoveryKeyringSource(t *testing.T) []byte {
	t.Helper()
	ctx := context.Background()
	_, provider, _, reg := selfManagedSource(t)
	tb, err := reg.GetTenant("auto")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	tb.Barrier().SetCeremonyDistributor(recoveryHolders{})
	if _, err := tb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	key, err := provider.TenantKey(ctx, "auto")
	if err != nil || key == nil || !seal.IsRecoveryKeyring(key.Keyring) {
		t.Fatalf("TenantKey = %+v, %v; want a recovery keyring", key, err)
	}
	return key.Keyring
}

// The Create hook on a wiped node registers a system-managed tenant from its
// carried recovery keyring: the barrier is imported still sealed, the node's
// own key does not open it, and a discard leaves nothing behind. A record
// naming another tenant, or a self-managed posture, is refused with nothing
// registered.
func TestStandaloneTenantHooks_CreateImportsARecoveryKeyringSealed(t *testing.T) {
	ctx := context.Background()
	keyring := recoveryKeyringSource(t)
	other, err := seal.NewSoftwareStrategy(ctx, []byte("wiped-node"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	reg := newVolumePooledRegistryWith(t, other)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hooks := StandaloneTenantHooks(reg, hostReg)

	for name, rec := range map[string][]byte{"record": []byte(`{"id":"auto","barrier_auto_unseal":true}`), "no record": nil} {
		t.Run(name, func(t *testing.T) {
			u := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "auto", Record: rec, Keyring: keyring}
			srcs, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{u}, hooks)
			if err != nil || len(srcs) != 1 || !srcs[0].Created {
				t.Fatalf("restore of a unit with a recovery keyring = %v; want the tenant created", err)
			}
			tb, err := reg.GetTenant("auto")
			if err != nil || !tb.IsSealed() {
				t.Fatalf("imported barrier = %v; want registered and sealed", err)
			}
			if tb.Status().Strategy != seal.StrategySystemBarrier {
				t.Fatalf("imported barrier strategy = %q; want system-managed", tb.Status().Strategy)
			}
			if has, err := tb.Barrier().HasRecoveryKeys(ctx); err != nil || !has {
				t.Fatalf("HasRecoveryKeys = %v, %v; want the carried recovery domain", has, err)
			}
			if err := reg.UnsealTenant(ctx, "auto", seal.Credentials{}); err == nil {
				t.Fatal("the recovery keyring unsealed under the wiped node's own key")
			}
			if err := srcs[0].Discard(ctx); err != nil {
				t.Fatalf("Discard: %v", err)
			}
			if _, err := reg.GetTenant("auto"); err == nil {
				t.Fatal("the discarded tenant is still registered")
			}
			if roots, _ := reg.TenantDataRootCandidates(ctx, "auto"); len(roots) != 0 {
				t.Fatalf("the discarded tenant keeps data roots %v", roots)
			}
		})
	}

	for name, rec := range map[string][]byte{
		"self-managed record": []byte(`{"id":"auto"}`),
		"other tenant":        []byte(`{"id":"other","barrier_auto_unseal":true}`),
		"bad record":          []byte(`{`),
	} {
		u := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "auto", Record: rec, Keyring: keyring}
		var unknown *TenantPostureUnknownError
		if _, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{u}, hooks); !errors.As(err, &unknown) {
			t.Fatalf("%s with a recovery keyring = %v; want TenantPostureUnknownError", name, err)
		}
		if _, err := reg.GetTenant("auto"); err == nil {
			t.Fatalf("%s: a refused restore left the tenant registered", name)
		}
	}
}

// The raft keyring supplier carries the recovery keyring of each unsealed,
// system-managed tenant with recovery keys, and nothing for a system-managed
// tenant without them, a self-managed tenant or a sealed one (plan 1777 F18,
// option (b)).
func TestRaftTenantKeyrings_CarriesOnlyRecoveryKeyrings(t *testing.T) {
	ctx := context.Background()
	_, _, _, reg := selfManagedSource(t)
	if got, err := (RaftTenantKeyrings{Barriers: reg}).RaftTenantKeyrings(ctx); err != nil || len(got) != 0 {
		t.Fatalf("before recovery keys: %+v, %v; want none", got, err)
	}
	if got, err := (RaftTenantKeyrings{}).RaftTenantKeyrings(ctx); err != nil || got != nil {
		t.Fatalf("no registry: %+v, %v; want none", got, err)
	}

	tb, err := reg.GetTenant("auto")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	tb.Barrier().SetCeremonyDistributor(recoveryHolders{})
	if _, err := tb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	for _, id := range []string{"plain", "sealed"} {
		if _, err := reg.RegisterBarrierTenant(ctx, id, true); err != nil {
			t.Fatalf("RegisterBarrierTenant %s: %v", id, err)
		}
		if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant %s: %v", id, err)
		}
	}
	stb, err := reg.GetTenant("sealed")
	if err != nil {
		t.Fatalf("GetTenant sealed: %v", err)
	}
	stb.Barrier().SetCeremonyDistributor(recoveryHolders{})
	if _, err := stb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys sealed: %v", err)
	}
	if err := reg.SealTenant("sealed"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}

	got, err := (RaftTenantKeyrings{Barriers: reg}).RaftTenantKeyrings(ctx)
	if err != nil || len(got) != 1 {
		t.Fatalf("RaftTenantKeyrings = %+v, %v; want auto's keyring only", got, err)
	}
	if got[0].TenantID != "auto" || !got[0].AutoUnseal || !seal.IsRecoveryKeyring(got[0].Keyring) {
		t.Fatalf("carried %+v; want auto's recovery keyring, system-managed", got[0])
	}
}
