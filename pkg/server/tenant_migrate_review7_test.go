// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// failSwapMigration runs a none-to-passphrase migration of a volume tenant
// holding kv-key whose first store swap fails after the journal commits.
func failSwapMigration(t *testing.T) (*seal.BarrierRegistry, *TenantHostRegistry, seal.MigrationOptions) {
	t.Helper()
	ctx := context.Background()
	reg, hostReg, _ := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	hostReg.SetLocalHomeHolder(&countingHomeHolder{})
	swapErr := errors.New("injected swap failure")
	hostReg.swapStoreDir = func(string) error { return swapErr }
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("review7-swap")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, swapErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected swap failure", err)
	}
	return reg, hostReg, opts
}

// A retry of a migration whose swap failed past its commit is refused
// before it mints anything: the staging root key, the only key the
// journal's recovery can adopt, survives it.
func TestTenantHostRegistry_MigrateEncryption_RetryAfterCommittedFailureKeepsStagingKey(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, opts := failSwapMigration(t)
	hostReg.swapStoreDir = nil

	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, seal.ErrMigrationInProgress) {
		t.Fatalf("retry MigrateEncryption = %v; want ErrMigrationInProgress", err)
	}
	tb, err := reg.GetTenant("vt")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	j, err := tb.Barrier().LoadMigrationJournal(ctx)
	if err != nil || j == nil || !j.Committed() {
		t.Fatalf("journal after the retry = %+v, %v; want the committed journal", j, err)
	}
	ok, err := tb.Barrier().Exists(ctx, j.StagingRootKeyPath)
	if err != nil || !ok {
		t.Fatalf("staging root key after the retry: exists=%v, %v; want kept", ok, err)
	}
}

// A second migration of a tenant is refused while one is running.
func TestTenantHostRegistry_MigrateEncryption_RefusesConcurrentRun(t *testing.T) {
	ctx := context.Background()
	_, hostReg, _ := migrateTestTenant(t, "vt")
	hostReg.migrating.Store("vt", new(byte))
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("review7-concurrent")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, seal.ErrMigrationInProgress) {
		t.Fatalf("MigrateEncryption during another run = %v; want ErrMigrationInProgress", err)
	}
	if _, still := hostReg.migrating.Load("vt"); !still {
		t.Fatal("the refused run cleared the running migration's claim")
	}
}

// A volume tenant re-attached after a migration whose swap failed past its
// commit is recovered from its journal, read through the tenant's own
// namespace: the swaps roll forward, the keyed root key is adopted, and the
// record written before the migration reads back under the new key.
func TestTenantHostRegistry_MigrateEncryption_ReattachRecoversFailedSwap(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, opts := failSwapMigration(t)
	if err := hostReg.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if err := reg.ReleaseTenant(ctx, "vt"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	reg.Attach(seal.WithMigrationRecoverer(
		func(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
			return database.RecoverInterruptedMigration(ctx, backend, rootKeyPath, nil)
		}))
	if _, _, err := reg.ReattachVolumeTenant(ctx, "vt", false); err != nil {
		t.Fatalf("ReattachVolumeTenant: %v", err)
	}
	reopenStrat, err := reopenStrategyFor(opts)
	if err != nil {
		t.Fatalf("reopenStrategyFor: %v", err)
	}
	if err := reg.UnsealTenantWithStrategy(ctx, "vt", reopenStrat, opts.Credentials); err != nil {
		t.Fatalf("UnsealTenantWithStrategy after recovery: %v", err)
	}
	tb, err := reg.GetTenant("vt")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if j, err := tb.Barrier().LoadMigrationJournal(ctx); err != nil || j != nil {
		t.Fatalf("journal after recovery = %+v, %v; want cleared", j, err)
	}
	if got := tenantStrategy(t, reg, "vt"); got != seal.StrategyPassphrase {
		t.Fatalf("strategy after recovery = %q; want passphrase", got)
	}

	fresh := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = fresh.CloseAll() })
	svcs, err := fresh.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services after recovery: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, svcs.KV.Get, "kv-key"); err != nil || string(got) != "kv-value" {
		t.Fatalf("KV.Get after recovery = %q, %v; want kv-value", got, err)
	}
}

// A migration that adopts the keyed root key but fails to install the keyed
// barrier keeps the home held: the source barrier is still registered, and
// a released hold would let a home open through it over swapped files.
func TestTenantHostRegistry_MigrateEncryption_ReplaceFailureKeepsHomeHeld(t *testing.T) {
	ctx := context.Background()
	_, hostReg, _ := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	holder := &countingHomeHolder{}
	hostReg.SetLocalHomeHolder(holder)
	replaceErr := errors.New("injected replace failure")
	hostReg.replaceBarrier = func(string, *seal.TenantBarrier) error { return replaceErr }
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("review7-replace")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, replaceErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected replace failure", err)
	}
	if holder.held.Load() != 1 || holder.released.Load() != 0 {
		t.Fatalf("home holds = %d, releases = %d; want the hold kept until the barrier is installed",
			holder.held.Load(), holder.released.Load())
	}
}
