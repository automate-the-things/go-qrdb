// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package seal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/volume"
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

	assertRecoveryOpens(t, tb, carried)
}

// assertRecoveryOpens fails unless the backup's recovery holders open tb,
// which then decrypts what the backed-up barrier wrote: the carried keyring
// is installed.
func assertRecoveryOpens(t *testing.T, tb *TenantBarrier, carried carriedTenant) {
	t.Helper()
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

// A root-key record that does not decode is stale: the carried keyring is
// installed over it. A tenant without one is not registered over it.
func TestRestoreVolumeTenants_UndecodableRootKeyRecord(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-undecodable"
	for _, carries := range []bool{true, false} {
		t.Run(fmt.Sprintf("carried=%v", carries), func(t *testing.T) {
			reg, carried := wipedNodeRegistry(t, tenantID)
			old := carried.holders.b
			if err := old.base.Put(ctx, old.config.RootKeyPath, []byte("}{")); err != nil {
				t.Fatal(err)
			}
			if carries {
				reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
			}
			if err := reg.RestoreVolumeTenants(ctx); err != nil {
				t.Fatalf("RestoreVolumeTenants: %v", err)
			}
			tb, err := reg.GetTenant(tenantID)
			if !carries {
				if !errors.Is(err, ErrTenantNotFound) {
					t.Fatalf("GetTenant = %v, want ErrTenantNotFound", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			assertRecoveryOpens(t, tb, carried)
		})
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

	// The tenant is registered now, sealed behind its own record: a second
	// restore reports the keyring again rather than skipping the tenant.
	err = reg.RestoreVolumeTenants(ctx)
	if !errors.As(err, &installErr) || !errors.Is(err, errCarriedKeyringRegistered) {
		t.Fatalf("second RestoreVolumeTenants = %v; want errCarriedKeyringRegistered", err)
	}
}

// siblingRegistry is a restart of reg's node: a new registry over the same
// system barrier, catalog and stores.
func siblingRegistry(t *testing.T, reg *BarrierRegistry) *BarrierRegistry {
	t.Helper()
	allocator, resolver := reg.volumeResources()
	next, err := NewBarrierRegistry(poolTestLogger(), reg.SystemBarrier(),
		WithVolumeAllocator(allocator), WithVolumeResolver(resolver), WithPerTenantRegistry(reg.perTenantRegistry()))
	if err != nil {
		t.Fatalf("NewBarrierRegistry (restart): %v", err)
	}
	return next
}

// tenantWrap reads the strategy's wrap in the stored root-key record of a
// registered tenant. A failed unseal rewrites the record's backoff state but
// not its wrap, and an installed recovery keyring has none.
func tenantWrap(t *testing.T, reg *BarrierRegistry, tenantID string) []byte {
	t.Helper()
	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(persistedRootKeyBlob(t, tb.Barrier()), &sealed); err != nil {
		t.Fatalf("decode the root-key record: %v", err)
	}
	if len(sealed.Ciphertext) == 0 {
		t.Fatal("the tenant's record holds no strategy wrap")
	}
	return sealed.Ciphertext
}

// A boot restore that runs again before the recovery quorum met finds the
// keyring it installed, which no strategy opens, and installs it again.
func TestRestoreVolumeTenants_CarriedKeyringInstallsAgainAfterRestart(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-rerun"

	first, carried := wipedNodeRegistry(t, tenantID)
	for i, reg := range []*BarrierRegistry{first, siblingRegistry(t, first)} {
		reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
		if err := reg.RestoreVolumeTenants(ctx); err != nil {
			t.Fatalf("restore %d: %v", i, err)
		}
		if reg.hasCarriedKeyring(tenantID) {
			t.Fatalf("restore %d left the keyring carried", i)
		}
	}
}

// A node that knows the tenant as self-managed keeps its record.
func TestRestoreVolumeTenants_SelfManagedPostureKeepsRecord(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-selfmanaged"

	first, carried := wipedNodeRegistry(t, tenantID)
	if err := first.RestoreVolumeTenants(ctx); err != nil { // records it self-managed
		t.Fatalf("first restore: %v", err)
	}
	before := tenantWrap(t, first, tenantID)
	reg := siblingRegistry(t, first)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	// The second restore finds the tenant registered, and reports it too.
	for i, want := range []error{errCarriedKeyringSelfManaged, errCarriedKeyringRegistered} {
		err := reg.RestoreVolumeTenants(ctx)
		var installErr *CarriedKeyringInstallError
		if !errors.As(err, &installErr) || installErr.TenantID != tenantID || !errors.Is(err, want) {
			t.Fatalf("restore %d = %v; want a CarriedKeyringInstallError: %v", i+1, err, want)
		}
		if !bytes.Equal(before, tenantWrap(t, reg, tenantID)) {
			t.Fatalf("restore %d replaced a self-managed tenant's record", i+1)
		}
		if !reg.hasCarriedKeyring(tenantID) {
			t.Fatalf("restore %d consumed the keyring without an install", i+1)
		}
	}
}

// An auto-unseal that fails for a reason that says nothing about the record
// leaves the record in place: it may be newer than the backup's keyring.
func TestRestoreVolumeTenants_OperationalUnsealFailureKeepsRecord(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-operational"

	reg, carried := wipedNodeRegistry(t, tenantID)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	var before []byte
	reg.Attach(WithStartupReadRetry(func(rctx context.Context, op string, read func(context.Context) error) error {
		err := read(rctx)
		if op == "volume tenant restore: re-attach" && err == nil {
			before = tenantWrap(t, reg, tenantID)
			if serr := reg.SystemBarrier().Seal(); serr != nil {
				t.Errorf("seal the system barrier: %v", serr)
			}
		}
		return err
	}))
	err := reg.RestoreVolumeTenants(ctx)
	var installErr *CarriedKeyringInstallError
	if !errors.As(err, &installErr) || !errors.Is(err, ErrSystemBarrierUnavailable) {
		t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError for the unavailable system barrier", err)
	}
	if !bytes.Equal(before, tenantWrap(t, reg, tenantID)) {
		t.Fatal("the record was replaced after an operational failure")
	}
	if !reg.hasCarriedKeyring(tenantID) {
		t.Fatal("the keyring was consumed without an install")
	}
}

// A tenant that cannot be registered yet keeps its keyring carried and
// fails the restore; the retry that opens the tenant by its own record drops
// the keyring.
func TestRestoreVolumeTenants_CarriedKeyringOutlivesFailedReads(t *testing.T) {
	ctx := context.Background()
	for name, arm := range map[string]func(*restoreFixture){
		"posture":   func(f *restoreFixture) { f.backend.fails.Store(1) },
		"re-attach": func(f *restoreFixture) { f.allocator.resolveFails.Store(1) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newRestoreFixture(t)
			reg := f.restart(t)
			reg.SetCarriedRecoveryKeyrings(map[string][]byte{f.tenantID: []byte("unneeded")})
			arm(f)
			err := reg.RestoreVolumeTenants(ctx)
			var installErr *CarriedKeyringInstallError
			if !errors.As(err, &installErr) || installErr.TenantID != f.tenantID || !errors.Is(err, errShardSettling) {
				t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError wrapping the read error", err)
			}
			if _, err := reg.GetTenant(f.tenantID); !errors.Is(err, ErrTenantNotFound) {
				t.Fatalf("GetTenant = %v, want ErrTenantNotFound", err)
			}
			if !reg.hasCarriedKeyring(f.tenantID) {
				t.Fatal("the keyring was dropped by a failed read")
			}

			if err := reg.RestoreVolumeTenants(ctx); err != nil {
				t.Fatalf("retry: %v", err)
			}
			tb, err := reg.GetTenant(f.tenantID)
			if err != nil {
				t.Fatalf("retry: GetTenant: %v", err)
			}
			if tb.IsSealed() {
				t.Fatal("retry: the tenant's own record did not open it")
			}
			if reg.hasCarriedKeyring(f.tenantID) {
				t.Fatal("a tenant its own record opened still carries a keyring")
			}

			// Registered and open: a keyring handed over late is not needed.
			reg.SetCarriedRecoveryKeyrings(map[string][]byte{f.tenantID: []byte("late")})
			if err := reg.RestoreVolumeTenants(ctx); err != nil {
				t.Fatalf("open tenant: %v", err)
			}
			if reg.hasCarriedKeyring(f.tenantID) {
				t.Fatal("an open tenant still carries a keyring")
			}
		})
	}
}

// afterReadBackend runs after once a Get of path was answered.
type afterReadBackend struct {
	StorageBackend
	path  string
	after func()
}

func (a afterReadBackend) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := a.StorageBackend.Get(ctx, key)
	if key == a.path {
		a.after()
	}
	return value, err
}

// afterDenyLogger runs after once a refused unseal was audited.
type afterDenyLogger struct{ after func() }

func (a afterDenyLogger) Log(_ context.Context, event *AuditEvent) error {
	if event.Action == "unseal" && event.Outcome == "deny" {
		a.after()
	}
	return nil
}

func (afterDenyLogger) Close() error { return nil }

// A key delivery that lands between the failed unseal and the install keeps
// its record, whether the unseal found a stale record or none: the carried
// keyring goes over the record the unseal saw and over no other.
func TestRestoreVolumeTenants_KeyDeliveryAfterFailedUnsealStays(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-delivery"

	for _, absent := range []bool{true, false} {
		t.Run(fmt.Sprintf("absent=%v", absent), func(t *testing.T) {
			reg, carried := wipedNodeRegistry(t, tenantID)
			old := carried.holders.b
			delivered := persistedRootKeyBlob(t, old)
			if absent {
				if err := old.base.Delete(ctx, old.config.RootKeyPath); err != nil {
					t.Fatal(err)
				}
			}
			reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})

			var deliveries int
			reg.Attach(WithStartupReadRetry(func(rctx context.Context, op string, read func(context.Context) error) error {
				err := read(rctx)
				if op != "volume tenant restore: re-attach" || err != nil {
					return err
				}
				tb, err := reg.GetTenant(tenantID)
				if err != nil {
					return err
				}
				b := tb.Barrier()
				real := b.base
				if absent {
					b.base = afterReadBackend{StorageBackend: real, path: b.config.RootKeyPath, after: func() {
						deliveries++
						b.base = real
						if ierr := b.ImportSealedBlob(ctx, delivered); ierr != nil {
							t.Errorf("ImportSealedBlob: %v", ierr)
						}
					}}
					return nil
				}
				b.config.AuditLogger = afterDenyLogger{after: func() {
					deliveries++
					if perr := real.Put(ctx, b.config.RootKeyPath, delivered); perr != nil {
						t.Errorf("deliver the record: %v", perr)
					}
				}}
				return nil
			}))

			err := reg.RestoreVolumeTenants(ctx)
			if deliveries != 1 {
				t.Fatalf("test precondition: %d deliveries, want 1", deliveries)
			}
			var installErr *CarriedKeyringInstallError
			if !errors.As(err, &installErr) || !errors.Is(err, ErrRecoveryKeyringReplaceConflict) {
				t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError for the changed record", err)
			}
			tb, err := reg.GetTenant(tenantID)
			if err != nil {
				t.Fatal(err)
			}
			if got := persistedRootKeyBlob(t, tb.Barrier()); !bytes.Equal(got, delivered) {
				t.Fatalf("stored record = %s, want the delivered one %s", got, delivered)
			}
			if !reg.hasCarriedKeyring(tenantID) {
				t.Fatal("the keyring was consumed without an install")
			}
		})
	}
}

// A carried keyring is installed only over the root-key record the failed
// unseal read.
func TestInstallCarriedKeyring_RefusesAnUnreadRecord(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-unread-record"

	reg, carried := wipedNodeRegistry(t, tenantID)
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}
	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		t.Fatal(err)
	}
	before := tenantWrap(t, reg, tenantID)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	installed, err := reg.installCarriedKeyring(ctx, tenantID, failedUnseal{barrier: tb})
	var installErr *CarriedKeyringInstallError
	if installed || !errors.As(err, &installErr) || !errors.Is(err, errCarriedKeyringRecordUnread) {
		t.Fatalf("installCarriedKeyring = %v, %v; want errCarriedKeyringRecordUnread", installed, err)
	}
	if !bytes.Equal(before, tenantWrap(t, reg, tenantID)) || !reg.hasCarriedKeyring(tenantID) {
		t.Fatal("the refused install changed the record or dropped the keyring")
	}
}

// A carried keyring is installed on the barrier whose unseal failed, not on
// one registered for the tenant since.
func TestInstallCarriedKeyring_RefusesAnotherBarrier(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-reregistered"

	reg, carried := wipedNodeRegistry(t, tenantID)
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}
	before := tenantWrap(t, reg, tenantID)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	installed, err := reg.installCarriedKeyring(ctx, tenantID, failedUnseal{barrier: &TenantBarrier{}})
	if installed || !errors.Is(err, errCarriedKeyringBarrier) {
		t.Fatalf("installCarriedKeyring = %v, %v; want errCarriedKeyringBarrier", installed, err)
	}
	if !bytes.Equal(before, tenantWrap(t, reg, tenantID)) || !reg.hasCarriedKeyring(tenantID) {
		t.Fatal("the refused install changed the record or dropped the keyring")
	}
}

// A posture record that does not decode says nothing about who manages the
// tenant's key: the carried keyring is not installed, and the record stays.
// Without a carried keyring the tenant comes back self-managed.
func TestRestoreVolumeTenants_InvalidPostureRecord(t *testing.T) {
	ctx := context.Background()
	invalid := []byte("}{not valid json")
	for _, carried := range []bool{true, false} {
		t.Run(fmt.Sprintf("carried=%v", carried), func(t *testing.T) {
			f := newRestoreFixture(t)
			path := tenantBarrierPostureStorePrefix + f.tenantID
			if err := f.system.Put(ctx, path, invalid); err != nil {
				t.Fatal(err)
			}
			reg := f.restart(t)
			if !carried {
				if err := reg.RestoreVolumeTenants(ctx); err != nil {
					t.Fatalf("RestoreVolumeTenants: %v", err)
				}
				if tb, err := reg.GetTenant(f.tenantID); err != nil || !tb.IsSealed() {
					t.Fatalf("GetTenant = %v; want the tenant registered and sealed", err)
				}
				return
			}

			reg.SetCarriedRecoveryKeyrings(map[string][]byte{f.tenantID: []byte("keyring")})
			err := reg.RestoreVolumeTenants(ctx)
			var installErr *CarriedKeyringInstallError
			if !errors.As(err, &installErr) || installErr.TenantID != f.tenantID || !errors.Is(err, errTenantPostureInvalid) {
				t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError for the posture record", err)
			}
			if got, err := f.system.Get(ctx, path); err != nil || !bytes.Equal(got, invalid) {
				t.Fatalf("posture record = %q, %v; want it as it was", got, err)
			}
			if _, err := reg.GetTenant(f.tenantID); !errors.Is(err, ErrTenantNotFound) {
				t.Fatalf("GetTenant = %v, want ErrTenantNotFound", err)
			}
			if !reg.hasCarriedKeyring(f.tenantID) {
				t.Fatal("the keyring was consumed without an install")
			}
		})
	}
}

// settlingPutBackend fails as many PutIfAbsents of a key ending in suffix as
// fails holds.
type settlingPutBackend struct {
	StorageBackend
	suffix string
	fails  atomic.Int32
}

func (b *settlingPutBackend) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if strings.HasSuffix(key, b.suffix) && b.fails.Add(-1) >= 0 {
		return false, errShardSettling
	}
	return b.StorageBackend.PutIfAbsent(ctx, key, value)
}

// A carried keyring is used only after the tenant's posture record is
// stored: after a failed write the tenant is left as it was, and the
// restart installs the keyring for a system-managed tenant.
func TestRestoreVolumeTenants_PostureWriteFailureKeepsKeyring(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-posture-write"

	first, carried := wipedNodeRegistry(t, tenantID)
	system := first.SystemBarrier()
	failing := &settlingPutBackend{StorageBackend: system.base, suffix: tenantBarrierPostureStorePrefix + tenantID}
	failing.fails.Store(1)
	system.base = failing
	old := carried.holders.b
	before, err := old.base.Get(ctx, old.config.RootKeyPath)
	if err != nil {
		t.Fatal(err)
	}

	first.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	err = first.RestoreVolumeTenants(ctx)
	var installErr *CarriedKeyringInstallError
	if !errors.As(err, &installErr) || installErr.TenantID != tenantID || !errors.Is(err, errShardSettling) {
		t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError wrapping the write error", err)
	}
	if !first.hasCarriedKeyring(tenantID) {
		t.Fatal("the keyring was consumed without an install")
	}
	if after, err := old.base.Get(ctx, old.config.RootKeyPath); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("the tenant's record changed (read: %v)", err)
	}

	reg := siblingRegistry(t, first)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants after the restart: %v", err)
	}
	if autoUnseal, found, err := reg.loadTenantBarrierPosture(ctx, tenantID); err != nil || !found || !autoUnseal {
		t.Fatalf("posture = auto %v found %v err %v, want system-managed", autoUnseal, found, err)
	}
	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	assertRecoveryOpens(t, tb, carried)
}

// unreadyResolver resolves no pool and lists open as this node's pools.
type unreadyResolver struct{ open []string }

func (r unreadyResolver) Root(_ context.Context, pool string) (string, error) {
	return "", &volume.PoolUnavailableError{Pool: pool}
}

func (r unreadyResolver) Pools() []string { return r.open }

// A carried keyring of a tenant whose pool is open on this node and not
// ready is reported; one whose pool is not open here is another node's.
func TestRestoreVolumeTenants_CarriedKeyringPoolNotReady(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-unready"
	first, carried := wipedNodeRegistry(t, tenantID)
	_, resolver := first.volumeResources()
	for _, local := range []bool{true, false} {
		t.Run(fmt.Sprintf("local=%v", local), func(t *testing.T) {
			reg := siblingRegistry(t, first)
			var open []string
			if local {
				open = resolver.Pools()
			}
			reg.Attach(WithVolumeResolver(unreadyResolver{open: open}))
			reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
			err := reg.RestoreVolumeTenants(ctx)
			if local {
				var installErr *CarriedKeyringInstallError
				var unavailable *volume.PoolUnavailableError
				if !errors.As(err, &installErr) || installErr.TenantID != tenantID || !errors.As(err, &unavailable) {
					t.Fatalf("RestoreVolumeTenants = %v; want a CarriedKeyringInstallError for the pool", err)
				}
			} else if err != nil {
				t.Fatalf("RestoreVolumeTenants = %v, want nil for another node's pool", err)
			}
			if !reg.hasCarriedKeyring(tenantID) {
				t.Fatal("the keyring was consumed without an install")
			}
		})
	}
}

// joinedInstallErrors returns the *CarriedKeyringInstallError of each tenant
// that err joins, by tenant.
func joinedInstallErrors(t *testing.T, err error) map[string]*CarriedKeyringInstallError {
	t.Helper()
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("error = %v, want joined install errors", err)
	}
	byTenant := make(map[string]*CarriedKeyringInstallError)
	for _, e := range joined.Unwrap() {
		var installErr *CarriedKeyringInstallError
		if !errors.As(e, &installErr) {
			t.Fatalf("joined error = %v, want a CarriedKeyringInstallError", e)
		}
		byTenant[installErr.TenantID] = installErr
	}
	return byTenant
}

// A restore that cannot list the tenants reports every carried keyring and
// keeps it. Without one it answers as it does for a registry that has nothing
// to restore: only a failed listing is an error.
func TestRestoreVolumeTenants_UnlistedTenantsFailEveryCarriedKeyring(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		arm         func(t *testing.T, f *restoreFixture) *BarrierRegistry
		cause       error
		withoutKeys error
	}{
		"list fails": {
			arm: func(t *testing.T, f *restoreFixture) *BarrierRegistry {
				f.allocator.listFails.Store(2)
				return f.restart(t)
			},
			cause:       errShardSettling,
			withoutKeys: errShardSettling,
		},
		"system barrier sealed": {
			arm: func(t *testing.T, f *restoreFixture) *BarrierRegistry {
				reg := f.restart(t)
				if err := f.system.Seal(); err != nil {
					t.Fatalf("seal the system barrier: %v", err)
				}
				return reg
			},
			cause: ErrSealed,
		},
		"no volume catalog": {
			arm: func(t *testing.T, f *restoreFixture) *BarrierRegistry {
				reg, err := NewBarrierRegistry(poolTestLogger(), f.system)
				if err != nil {
					t.Fatalf("NewBarrierRegistry: %v", err)
				}
				return reg
			},
			cause: errCarriedKeyringNoCatalog,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRestoreFixture(t)
			reg := tc.arm(t, f)
			if err := reg.RestoreVolumeTenants(ctx); !errors.Is(err, tc.withoutKeys) {
				t.Fatalf("without a carried keyring: RestoreVolumeTenants = %v, want %v", err, tc.withoutKeys)
			}

			reg.SetCarriedRecoveryKeyrings(map[string][]byte{f.tenantID: []byte("one"), "vol-other": []byte("two")})
			failed := joinedInstallErrors(t, reg.RestoreVolumeTenants(ctx))
			for _, id := range []string{f.tenantID, "vol-other"} {
				if failed[id] == nil || !errors.Is(failed[id], tc.cause) {
					t.Errorf("install error of %s = %v, want the cause %v", id, failed[id], tc.cause)
				}
				if !reg.hasCarriedKeyring(id) {
					t.Errorf("the keyring of %s was dropped without an install", id)
				}
			}
		})
	}
}

// A carried keyring whose tenant has no Assignment is reported, next to the
// tenants that were restored, and stays carried. One of a tenant whose
// records were dropped goes with them.
func TestRestoreVolumeTenants_CarriedKeyringWithoutAssignment(t *testing.T) {
	ctx := context.Background()
	const missing = "vol-unassigned"
	f := newRestoreFixture(t)
	reg := f.restart(t)
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{f.tenantID: []byte("unneeded"), missing: []byte("keyring")})

	failed := joinedInstallErrors(t, reg.RestoreVolumeTenants(ctx))
	if len(failed) != 1 || failed[missing] == nil || !errors.Is(failed[missing], errCarriedKeyringUnassigned) {
		t.Fatalf("install errors = %v, want errCarriedKeyringUnassigned for %s only", failed, missing)
	}
	if !reg.hasCarriedKeyring(missing) {
		t.Fatal("the keyring was dropped without an install")
	}
	if tb, err := reg.GetTenant(f.tenantID); err != nil || tb.IsSealed() {
		t.Fatalf("GetTenant(%s) = %v; want the assigned tenant restored and open", f.tenantID, err)
	}

	if err := reg.DropTenantRecords(ctx, missing); err != nil {
		t.Fatalf("DropTenantRecords: %v", err)
	}
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants after the tenant's records were dropped: %v", err)
	}
}

// The carried keyring of a tenant without an Assignment that is registered
// here is settled by its barrier: an open one does not need it.
func TestRestoreVolumeTenants_CarriedKeyringOfRegisteredUnassignedTenant(t *testing.T) {
	ctx := context.Background()
	const tenantID = "keyspace-tenant"
	f := newRestoreFixture(t)
	reg := f.restart(t)
	tb, err := reg.RegisterTenantDefault(tenantID)
	if err != nil {
		t.Fatalf("RegisterTenantDefault: %v", err)
	}
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: []byte("keyring")})
	failed := joinedInstallErrors(t, reg.RestoreVolumeTenants(ctx))
	if failed[tenantID] == nil || !errors.Is(failed[tenantID], errCarriedKeyringRegistered) {
		t.Fatalf("sealed tenant: install errors = %v, want errCarriedKeyringRegistered", failed)
	}
	if err := tb.Initialize(ctx, MustCredentials(ctx, []byte("pool-test-pass"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := reg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("open tenant: RestoreVolumeTenants = %v", err)
	}
	if reg.hasCarriedKeyring(tenantID) {
		t.Fatal("an open tenant still carries a keyring")
	}
}

// A posture record stored between the restore's read, which found none, and
// its write stays, and decides whether the keyring is installed.
func TestRestoreVolumeTenants_ConcurrentPostureStays(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-posture-race"
	for name, tc := range map[string]struct {
		store func(reg *BarrierRegistry) error
		want  error
		auto  bool
	}{
		"self-managed registration": {
			store: func(reg *BarrierRegistry) error {
				_, _, err := reg.RegisterVolumeTenant(ctx, tenantID, false)
				return err
			},
			want: ErrTenantAlreadyExists,
		},
		"self-managed record": {
			store: func(reg *BarrierRegistry) error { return reg.persistTenantBarrierPosture(ctx, tenantID, false) },
			want:  errCarriedKeyringSelfManaged,
		},
		"system-managed record": {
			store: func(reg *BarrierRegistry) error { return reg.persistTenantBarrierPosture(ctx, tenantID, true) },
			auto:  true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			reg, carried := wipedNodeRegistry(t, tenantID)
			reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: carried.keyring})
			stored := 0
			reg.Attach(WithStartupReadRetry(func(rctx context.Context, op string, read func(context.Context) error) error {
				if op == "volume tenant restore: barrier posture write" {
					stored++
					if err := tc.store(reg); err != nil {
						t.Errorf("store the posture: %v", err)
					}
				}
				return read(rctx)
			}))

			err := reg.RestoreVolumeTenants(ctx)
			if stored != 1 {
				t.Fatalf("test precondition: %d concurrent records, want 1", stored)
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("RestoreVolumeTenants = %v, want %v", err, tc.want)
			}
			if auto, found, err := reg.loadTenantBarrierPosture(ctx, tenantID); err != nil || !found || auto != tc.auto {
				t.Errorf("posture = auto %v found %v err %v, want the stored auto %v", auto, found, err, tc.auto)
			}
			if installed := !reg.hasCarriedKeyring(tenantID); installed != tc.auto {
				t.Errorf("keyring installed = %v, want %v", installed, tc.auto)
			}
		})
	}
}

// vanishingBackend answers a PutIfAbsent as if the key were stored.
type vanishingBackend struct{ StorageBackend }

func (vanishingBackend) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, nil }

// A posture record that is gone again when it is read back decides nothing.
func TestCreateTenantBarrierPosture_RecordGoneAgain(t *testing.T) {
	f := newRestoreFixture(t)
	reg := f.restart(t)
	f.system.base = vanishingBackend{f.system.base}
	if auto, err := reg.createTenantBarrierPosture(context.Background(), "vol-vanished"); auto || !errors.Is(err, errTenantPostureUnsettled) {
		t.Fatalf("createTenantBarrierPosture = %v, %v; want errTenantPostureUnsettled", auto, err)
	}
}

// A carried keyring of a strategy the tenant's barrier does not have is not
// installed: its recovery quorum could not open the tenant.
func TestRestoreVolumeTenants_CarriedKeyringOfUnregisteredStrategy(t *testing.T) {
	ctx := context.Background()
	const tenantID = "vol-other-strategy"
	reg, carried := wipedNodeRegistry(t, tenantID)
	var keyring recoveryKeyring
	if err := json.Unmarshal(carried.keyring, &keyring); err != nil {
		t.Fatal(err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(keyring.Sealed, &sealed); err != nil {
		t.Fatal(err)
	}
	sealed.Strategy = StrategyPassphrase
	var err error
	if keyring.Sealed, err = json.Marshal(&sealed); err != nil {
		t.Fatal(err)
	}
	blob, err := json.Marshal(keyring)
	if err != nil {
		t.Fatal(err)
	}

	reg.SetCarriedRecoveryKeyrings(map[string][]byte{tenantID: blob})
	failed := joinedInstallErrors(t, reg.RestoreVolumeTenants(ctx))
	if failed[tenantID] == nil || !errors.Is(failed[tenantID], ErrStrategyNotFound) {
		t.Fatalf("install errors = %v, want ErrStrategyNotFound for %s", failed, tenantID)
	}
	tenantWrap(t, reg, tenantID) // the record still holds its own wrap
	if !reg.hasCarriedKeyring(tenantID) {
		t.Fatal("the keyring was consumed without an install")
	}
}

func TestIsStaleRecordError(t *testing.T) {
	for _, err := range []error{ErrDecryptionFailed, ErrNotInitialized, ErrCorruptRootKey} {
		if !isStaleRecordError(fmt.Errorf("unseal: %w", err)) {
			t.Errorf("%v is not taken for a stale record", err)
		}
	}
	for _, err := range []error{context.Canceled, ErrSealed, ErrSystemBarrierUnavailable, ErrStrategyNotFound, errShardSettling} {
		if isStaleRecordError(err) {
			t.Errorf("%v is taken for a stale record", err)
		}
	}
}
