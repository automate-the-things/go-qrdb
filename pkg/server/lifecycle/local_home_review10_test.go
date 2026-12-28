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
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
)

// failHomeSwapMigration runs a migration of tenant "vt" whose swap of the
// standalone home's store fails past the journal's commit, after a record
// was written through the home, then closes the tenant's Host and releases
// its barrier, as an in-process recovery begins. The home is left held.
func failHomeSwapMigration(t *testing.T) (*homeFixture, seal.MigrationOptions) {
	t.Helper()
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
	homeDir := f.homes.HomeDir("vt")
	swapErr := errors.New("injected home swap failure")
	t.Cleanup(migratefault.SetSwapStoreDir(func(dir string) error {
		if strings.HasPrefix(dir, homeDir) {
			return swapErr
		}
		return database.SwapStoreDir(dir)
	}))
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("review10-home-swap")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, swapErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected home swap failure", err)
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "vt")); !errors.Is(err, ErrLocalHomeHeld) {
		t.Fatalf("home open after the failed swap = %v; want ErrLocalHomeHeld", err)
	}
	if err := hostReg.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if err := f.reg.ReleaseTenant(ctx, "vt"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	return f, opts
}

// TestLocalHome_RecoveryRetriesAFailedJournalRead: a journal read that
// fails once while the recovered barrier unseals does not strand the home:
// the read is retried while that barrier stays current, and the home opens
// with no further seal cycle (#2615 review 10, finding 1).
func TestLocalHome_RecoveryRetriesAFailedJournalRead(t *testing.T) {
	ctx := context.Background()
	f, opts := failHomeSwapMigration(t)

	f.reg.Attach(seal.WithMigrationRecoverer(
		func(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
			return database.RecoverInterruptedMigration(ctx, backend, rootKeyPath, nil)
		}))
	if _, _, err := f.reg.ReattachVolumeTenant(ctx, "vt", false); err != nil {
		t.Fatalf("ReattachVolumeTenant: %v", err)
	}
	var reads atomic.Int32
	t.Cleanup(migratefault.SetJournalReadFault(func(string) error {
		if reads.Add(1) == 1 {
			return errors.New("injected transient journal read failure")
		}
		return nil
	}))
	if err := f.reg.UnsealTenant(ctx, "vt", opts.Credentials); err != nil {
		t.Fatalf("UnsealTenant after recovery: %v", err)
	}
	if reads.Load() == 0 {
		t.Fatal("the recovered barrier's unseal read no journal")
	}

	recovered := f.barrier(t, "vt")
	deadline := time.Now().Add(10 * time.Second)
	var (
		h   *LocalTenantHome
		err error
	)
	for {
		if h, err = f.homes.openUnleased(recovered); !errors.Is(err, ErrLocalHomeHeld) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("home still held %v after a single failed journal read (reads %d)", 10*time.Second, reads.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("home open after the retried read: %v", err)
	}
	if got, err := h.Store().Get(ctx, "record/1"); err != nil || string(got) != "home-value" {
		t.Fatalf("home Get after recovery = %q, %v; want home-value", got, err)
	}
}

// TestLocalHome_UnrelatedBarrierKeepsTheHold: a barrier registered for the
// failed migration's tenant ID over another backend -- which has no journal
// of that migration -- does not release the home's hold when it unseals:
// only a barrier over the migration's own store, whose registration ran the
// journal's recovery, does (#2615 review 10, finding 4).
func TestLocalHome_UnrelatedBarrierKeepsTheHold(t *testing.T) {
	ctx := context.Background()
	f, _ := failHomeSwapMigration(t)

	if _, err := f.reg.RegisterTenant(ctx, "vt", seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "vt/root-key"}, seal.NewNoneStrategy()); err != nil {
		t.Fatalf("RegisterTenant over another backend: %v", err)
	}
	if err := f.reg.InitializeTenant(ctx, "vt", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "vt")); !errors.Is(err, ErrLocalHomeHeld) {
		t.Fatalf("home open under an unrelated barrier = %v; want ErrLocalHomeHeld", err)
	}
}
