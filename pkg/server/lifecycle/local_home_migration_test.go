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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// writeLegacyHomeRecord writes a record under the tenant.HomeName keyspace
// of tb's barrier backend, where earlier builds kept the tenant's home.
func writeLegacyHomeRecord(t *testing.T, tb *seal.TenantBarrier, key string, value []byte) {
	t.Helper()
	kv, err := seal.NewTenantBarrierKVStore(tb)
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	if err := kv.Put(context.Background(), tenant.HomeName+"/"+key, value); err != nil {
		t.Fatalf("Put(legacy %s): %v", key, err)
	}
}

// TestLocalHome_LegacyHomeRecordsRefused: a tenant whose barrier backend
// still holds the home records of an earlier build gets no new, empty home
// over them (which would lose its users and keyring): the open is refused
// with ErrLegacyHomeRecords, and no home directory is created.
func TestLocalHome_LegacyHomeRecordsRefused(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	writeLegacyHomeRecord(t, tb, "user/1", []byte("legacy"))

	_, err := f.homes.openUnleased(tb)
	if !errors.Is(err, ErrLegacyHomeRecords) {
		t.Fatalf("Open over legacy home records = %v; want ErrLegacyHomeRecords", err)
	}
	if _, _, err := f.homes.OpenHome(context.Background(), tb); !errors.Is(err, ErrLegacyHomeRecords) {
		t.Fatalf("OpenHome over legacy home records = %v; want ErrLegacyHomeRecords", err)
	}
	if _, serr := os.Stat(f.homes.HomeDir("acme")); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("a refused home left its directory: stat = %v", serr)
	}
	// A tenant without legacy records opens as before.
	openHome(t, f.homes, f.addTenant(t, "fresh"))
}

// TestLocalHome_MigrationReencryptsLegacyHomeRecords: an encryption
// migration re-encrypts the home records an earlier build left in the
// barrier backend, so none stays under the source key: after a none to
// passphrase migration the record still reads back through the keyed
// barrier.
func TestLocalHome_MigrationReencryptsLegacyHomeRecords(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	tb := f.addTenant(t, "vt")
	writeLegacyHomeRecord(t, tb, "user/1", []byte("qrdb1729legacy"))

	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(f.homes)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("legacy-migrate")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); err != nil {
		t.Fatalf("MigrateEncryption: %v", err)
	}
	kv, err := seal.NewTenantBarrierKVStore(f.barrier(t, "vt"))
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	v, err := kv.Get(ctx, tenant.HomeName+"/user/1")
	if err != nil || string(v) != "qrdb1729legacy" {
		t.Fatalf("legacy home record after migration = %q, %v; want it re-encrypted under the keyed barrier", v, err)
	}
}

// TestLocalHome_MigrationRefusesHomeItCannotRecode: an encryption migration
// of a tenant whose home it cannot re-encrypt fails with
// ErrLocalHomeNotRecodable before it swaps the barrier, and the tenant's
// home still serves its records afterwards.
func TestLocalHome_MigrationRefusesHomeItCannotRecode(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "vt")
	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(mem)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	h, err := mem.openUnleased(tb)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := h.Store().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("refuse-migrate")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("MigrateEncryption over a memory home = %v; want ErrLocalHomeNotRecodable", err)
	}
	h, err = mem.openUnleased(f.barrier(t, "vt"))
	if err != nil {
		t.Fatalf("Open after the refused migration: %v", err)
	}
	if v, err := h.Store().Get(ctx, "k"); err != nil || string(v) != "v" {
		t.Fatalf("Get after the refused migration = %q, %v; want v", v, err)
	}
}

// TestLocalHome_ShamirMigrationRefusesHomeBeforeDistributingShares: a
// Shamir migration of a tenant whose home it cannot re-encrypt is refused
// with ErrLocalHomeNotRecodable before its ceremony mints the new key, so
// no Security Officer receives a share of a key no barrier will hold.
func TestLocalHome_ShamirMigrationRefusesHomeBeforeDistributingShares(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "vt")
	custody := sealtest.NewCustody("h1", "h2", "h3")
	custody.Install(tb.Barrier())
	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(mem)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	if _, err := mem.openUnleased(tb); err != nil {
		t.Fatalf("Open: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy:  seal.StrategyShamir,
		Mechanism:       seal.MechanismSwap,
		Availability:    seal.AvailabilityQuiesced,
		ShamirThreshold: 2,
		ShamirTotal:     3,
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("MigrateEncryption(shamir) over a memory home = %v; want ErrLocalHomeNotRecodable", err)
	}
	for _, h := range []string{"h1", "h2", "h3"} {
		if custody.Distributor.Share(seal.DomainUnseal, h) != "" {
			t.Fatalf("holder %s received a share from a migration the home refused", h)
		}
	}
}

// TestLocalHome_FailedSwapRecoveryReopensHome: a migration whose swap of
// the standalone home's store fails after the journal commits keeps the
// home held closed -- an unseal of the source barrier does not reopen it --
// and the journal's in-process recovery, once it installs and unseals the
// keyed barrier, releases the hold: the record written through the home
// before the migration reads back through the same LocalTenantHomes.
func TestLocalHome_FailedSwapRecoveryReopensHome(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	tb := f.addTenant(t, "vt")

	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(f.homes)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := openHome(t, f.homes, tb).Store().Put(ctx, "record/1", []byte("home-value")); err != nil {
		t.Fatalf("home Put: %v", err)
	}

	// Fail only the home's swap: the Host's stores are swapped, the home's
	// re-encrypted copy is left beside it for the recovery to swap in.
	homeDir := f.homes.HomeDir("vt")
	swapErr := errors.New("injected home swap failure")
	homeSwaps := 0
	t.Cleanup(migratefault.SetSwapStoreDir(func(dir string) error {
		if strings.HasPrefix(dir, homeDir) {
			homeSwaps++
			return swapErr
		}
		return database.SwapStoreDir(dir)
	}))
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("failed-home-swap")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, swapErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected home swap failure", err)
	}
	if homeSwaps != 1 {
		t.Fatalf("home swaps attempted = %d; want 1 (the home's store must be in the migration)", homeSwaps)
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "vt")); !errors.Is(err, ErrLocalHomeHeld) {
		t.Fatalf("home open after the failed swap = %v; want ErrLocalHomeHeld", err)
	}
	// The source barrier unsealing again does not release the hold.
	if err := f.reg.SealTenant("vt"); err != nil {
		t.Fatalf("SealTenant(source): %v", err)
	}
	if err := f.reg.UnsealTenant(ctx, "vt", seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant(source): %v", err)
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "vt")); !errors.Is(err, ErrLocalHomeHeld) {
		t.Fatalf("home open after the source's unseal = %v; want ErrLocalHomeHeld", err)
	}

	// In-process recovery: the Host closes, the barrier is released and
	// reattached, its journal rolled forward, and the tenant unseals under
	// the migration's credentials.
	if err := hostReg.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if err := f.reg.ReleaseTenant(ctx, "vt"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	f.reg.Attach(seal.WithMigrationRecoverer(
		func(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
			return database.RecoverInterruptedMigration(ctx, backend, rootKeyPath, nil)
		}))
	if _, _, err := f.reg.ReattachVolumeTenant(ctx, "vt", false); err != nil {
		t.Fatalf("ReattachVolumeTenant: %v", err)
	}
	if err := f.reg.UnsealTenant(ctx, "vt", opts.Credentials); err != nil {
		t.Fatalf("UnsealTenant after recovery: %v", err)
	}
	recovered := f.barrier(t, "vt")
	if j, err := recovered.Barrier().LoadMigrationJournal(ctx); err != nil || j != nil {
		t.Fatalf("journal after recovery = %+v, %v; want cleared", j, err)
	}
	if got, err := openHome(t, f.homes, recovered).Store().Get(ctx, "record/1"); err != nil || string(got) != "home-value" {
		t.Fatalf("home Get after recovery = %q, %v; want home-value", got, err)
	}
}
