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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
)

// TestLocalHome_FailedSwapRecoveryReopensHome: a migration whose swap of
// the standalone home's store fails after the journal commits keeps the
// home held closed -- an unseal of the source barrier does not reopen it --
// and the journal's in-process recovery, once it installs and unseals the
// keyed barrier, releases the hold: the record written through the home
// before the migration reads back through the same LocalTenantHomes
// (#2615 review 9, findings 1 and 7).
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
		Credentials:    seal.MustCredentials(ctx, []byte("review9-home-swap")),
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
