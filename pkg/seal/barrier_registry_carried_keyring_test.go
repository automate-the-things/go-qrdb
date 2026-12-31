package seal

import (
	"context"
	"errors"
	"testing"
)

// wipedNodeRegistry registers and initializes a system-managed volume tenant
// under one system barrier, then returns a second registry over the same
// volume pool but a NEW system barrier: the node a raft boot restore wiped.
// The tenant's posture record lived in the old system barrier, so the new
// registry finds none, and the system strategy no longer unwraps its DEK.
func wipedNodeRegistry(t *testing.T, tenantID string) (*BarrierRegistry, carriedTenant) {
	t.Helper()
	ctx := context.Background()
	system, opts, _ := newShareableComponents(t)
	if err := system.Initialize(ctx, MustCredentials(ctx, []byte("pool-test-pass"))); err != nil {
		t.Fatalf("system barrier Initialize: %v", err)
	}
	reg1, err := NewBarrierRegistry(poolTestLogger(), system, opts...)
	if err != nil {
		t.Fatalf("NewBarrierRegistry (old node): %v", err)
	}
	reserveVolumeTenant(t, reg1, tenantID)
	if _, _, err := reg1.RegisterVolumeTenant(ctx, tenantID, true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg1.InitializeTenant(ctx, tenantID, Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}

	// The backup: the tenant's recovery holders and the keyring a raft
	// backup carries for it, exported from the tenant's own barrier.
	tb1, err := reg1.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant (old node): %v", err)
	}
	b1 := tb1.Barrier()
	f := &holderFixture{t: t, b: b1, dist: newCaptureDistributor(), verifier: newTestVerifier()}
	f.dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	b1.SetCeremonyDistributor(f.dist)
	b1.SetHolderVerifier(f.verifier)
	if _, err := b1.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	ct, err := b1.Encrypt([]byte("tenant row"))
	if err != nil {
		t.Fatal(err)
	}
	keyring, err := b1.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	// The pool's record is stale: it has lost the recovery wrap, so only an
	// installed keyring lets the recovery holders open the tenant.
	if err := b1.base.Delete(ctx, b1.wrappedKeyPath(DomainRecovery)); err != nil {
		t.Fatalf("drop the pool's recovery record: %v", err)
	}

	wiped := newPoolSystemBarrier(t)
	if err := wiped.Initialize(ctx, MustCredentials(ctx, []byte("new-node-pass"))); err != nil {
		t.Fatalf("new system barrier Initialize: %v", err)
	}
	reg2, err := NewBarrierRegistry(poolTestLogger(), wiped, opts...)
	if err != nil {
		t.Fatalf("NewBarrierRegistry (wiped node): %v", err)
	}
	if _, found, err := reg2.loadTenantBarrierPosture(ctx, tenantID); err != nil || found {
		t.Fatalf("wiped node posture record: found=%v err=%v, want none", found, err)
	}
	return reg2, carriedTenant{keyring: keyring, ciphertext: ct, holders: f}
}

// carriedTenant is what the backup of a system-managed tenant carries, and
// the recovery holders that can open it.
type carriedTenant struct {
	keyring    []byte
	ciphertext []byte
	holders    *holderFixture
}

func TestRestoreVolumeTenants_CarriedKeyringStandsInForMissingPosture(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-carried"

	reg, carried := wipedNodeRegistry(t, tenantID)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}

	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if !tb.IsSealed() {
		t.Fatal("tenant unsealed under a system barrier that never wrapped its DEK")
	}
	if reg.hasCarriedKeyring(tenantID) {
		t.Fatal("the carried keyring was not consumed: the tenant was restored self-managed")
	}
	if autoUnseal, found, err := reg.loadTenantBarrierPosture(ctx, tenantID); err != nil || !found || !autoUnseal {
		t.Fatalf("restored posture = auto %v found %v err %v, want system-managed", autoUnseal, found, err)
	}

	// Installed: the backup's recovery holders open the barrier and it
	// decrypts what the backed-up barrier wrote.
	b := tb.Barrier()
	h := carried.holders
	b.SetHolderVerifier(h.verifier)
	rf := &holderFixture{t: t, b: b, dist: h.dist, verifier: h.verifier}
	if o := rf.quorum(DomainRecovery, OpRecover, "r1", "r2"); !o.Complete {
		t.Fatalf("recovery incomplete: %+v", o)
	}
	if b.IsSealed() {
		t.Fatal("the recovery quorum did not unseal the restored tenant")
	}
	if pt, err := b.Decrypt(carried.ciphertext); err != nil || string(pt) != "tenant row" {
		t.Fatalf("Decrypt after recovery = %q, %v", pt, err)
	}
}

func TestRestoreVolumeTenants_NoPostureNoCarriedKeyringStaysSelfManaged(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-uncarried"

	reg, _ := wipedNodeRegistry(t, tenantID)
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}

	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if !tb.IsSealed() {
		t.Fatal("a tenant without posture or carried keyring must stay sealed")
	}
	if autoUnseal, found, err := reg.loadTenantBarrierPosture(ctx, tenantID); err != nil || !found || autoUnseal {
		t.Fatalf("restored posture = auto %v found %v err %v, want self-managed", autoUnseal, found, err)
	}
}

// A carried keyring that does not install fails the boot restore and stays
// carried, rather than leaving the tenant behind a stale record its
// recovery holders cannot open while the restore reports success.
func TestRestoreVolumeTenants_CarriedKeyringInstallFailureIsReturned(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-badkeyring"

	reg, _ := wipedNodeRegistry(t, tenantID)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: []byte("not a keyring")})
	err := reg.RestoreVolumeTenants(ctx)
	var installErr *CarriedKeyringInstallError
	if !errors.As(err, &installErr) || installErr.TenantID != tenantID {
		t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError for %s", err, tenantID)
	}
	if !reg.hasCarriedKeyring(tenantID) {
		t.Fatal("the keyring was consumed by a failed install")
	}
}
