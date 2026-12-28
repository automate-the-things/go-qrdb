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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// fileHomeHolder holds a "home" whose store directory is a regular file,
// which no recode can open, and counts the releases of its holds.
type fileHomeHolder struct {
	countingHomeHolder
	dir string
}

func (h *fileHomeHolder) HoldHome(id string) (string, func(), error) {
	_, release, err := h.countingHomeHolder.HoldHome(id)
	return h.dir, release, err
}

// failingDataRoot resolves no tenant's data root.
type failingDataRoot struct{ err error }

func (f failingDataRoot) dataRootOf(context.Context, string) (string, error) { return "", f.err }

func (failingDataRoot) isVolumeTenant(context.Context, string) (bool, error) { return true, nil }

// passphraseOpts is a quiesced none-to-passphrase migration by mechanism m.
func passphraseOpts(ctx context.Context, m seal.MigrationMechanism, secret string) seal.MigrationOptions {
	return seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      m,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte(secret)),
	}
}

// hostErrOp returns the Op of the TenantHostError err wraps, or "".
func hostErrOp(err error) string {
	var he *TenantHostError
	if errors.As(err, &he) {
		return he.Op
	}
	return ""
}

// A home that cannot be re-encrypted fails the migration before its
// commit: the journal is rolled back to terminal, every keyed sibling is
// removed, the home's hold is released, the tenant keeps its source
// strategy and its records, and a later migration of it runs.
func TestTenantHostRegistry_MigrateEncryption_HomeRecodeFailureRollsBack(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, dataRoot := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	notAStore := filepath.Join(t.TempDir(), "home")
	if err := os.WriteFile(notAStore, []byte("not a store"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	holder := &fileHomeHolder{dir: notAStore}
	hostReg.SetLocalHomeHolder(holder)

	err = hostReg.MigrateEncryption(ctx, "vt", passphraseOpts(ctx, seal.MechanismSwap, "home-recode"))
	if op := hostErrOp(err); op != "migrate-recode-home" {
		t.Fatalf("MigrateEncryption = %v (op %q); want the migrate-recode-home failure", err, op)
	}
	tb, err := reg.GetTenant("vt")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if j, jerr := tb.Barrier().LoadMigrationJournal(ctx); jerr != nil || (j != nil && !j.Terminal()) {
		t.Fatalf("journal after the rolled-back migration = %+v, %v; want none or terminal", j, jerr)
	}
	hostRoot := filepath.Join(dataRoot, "databases")
	for _, dir := range []string{
		filepath.Join(hostRoot, "nodehost", "snapshots", fmt.Sprintf("shard-%d", shard.ShardKV)),
		filepath.Join(hostRoot, "wal"),
		notAStore,
	} {
		if _, serr := os.Stat(dir + database.KeyedDirSuffix); !os.IsNotExist(serr) {
			t.Fatalf("keyed sibling of %s after the rollback: stat err %v; want removed", dir, serr)
		}
	}
	if holder.held.Load() != 1 || holder.released.Load() != 1 {
		t.Fatalf("home holds = %d, releases = %d; want the hold released by the rollback",
			holder.held.Load(), holder.released.Load())
	}
	if got := tenantStrategy(t, reg, "vt"); got != seal.StrategyNone {
		t.Fatalf("strategy after the rollback = %q; want none", got)
	}
	svcs, err = hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services after the rollback: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, svcs.KV.Get, "kv-key"); err != nil || string(got) != "kv-value" {
		t.Fatalf("KV.Get after the rollback = %q, %v; want kv-value", got, err)
	}

	hostReg.SetLocalHomeHolder(&countingHomeHolder{})
	if err := hostReg.MigrateEncryption(ctx, "vt", passphraseOpts(ctx, seal.MechanismSwap, "home-recode")); err != nil {
		t.Fatalf("MigrateEncryption after the rollback: %v", err)
	}
	if got := tenantStrategy(t, reg, "vt"); got != seal.StrategyPassphrase {
		t.Fatalf("strategy after the later migration = %q; want passphrase", got)
	}
}

// An in-place migration re-encrypts the tenant's store files where they lie
// and installs the keyed barrier: the record written before it reads back.
func TestTenantHostRegistry_MigrateEncryption_InPlace(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, _ := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", passphraseOpts(ctx, seal.MechanismInPlace, "in-place")); err != nil {
		t.Fatalf("MigrateEncryption(in-place): %v", err)
	}
	if got := tenantStrategy(t, reg, "vt"); got != seal.StrategyPassphrase {
		t.Fatalf("strategy after the in-place migration = %q; want passphrase", got)
	}
	svcs, err = hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services after the migration: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, svcs.KV.Get, "kv-key"); err != nil || string(got) != "kv-value" {
		t.Fatalf("KV.Get after the in-place migration = %q, %v; want kv-value", got, err)
	}
}

// A migration of a tenant with no registered barrier, or whose data root
// cannot be resolved or is unset, is refused before anything is minted: the
// tenant's barrier carries no journal and keeps its strategy.
func TestTenantHostRegistry_MigrateEncryption_RefusedBeforeMint(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, _ := migrateTestTenant(t, "vt")
	opts := passphraseOpts(ctx, seal.MechanismSwap, "refused")

	if err := hostReg.MigrateEncryption(ctx, "no-such-tenant", opts); hostErrOp(err) != "migrate-barrier-lookup" {
		t.Fatalf("MigrateEncryption(unregistered) = %v; want a migrate-barrier-lookup refusal", err)
	}

	rootErr := errors.New("injected data root failure")
	for _, tc := range []struct {
		name    string
		tenants tenantInfoSource
		want    error
	}{
		{"unresolved", failingDataRoot{err: rootErr}, rootErr},
		{"unset", staticDataRoot{}, ErrTenantDataRootUnset},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewTenantHostRegistry(reg, tc.tenants, volTestLogger())
			t.Cleanup(func() { _ = r.CloseAll() })
			err := r.MigrateEncryption(ctx, "vt", opts)
			if hostErrOp(err) != "migrate-data-root" || !errors.Is(err, tc.want) {
				t.Fatalf("MigrateEncryption = %v; want a migrate-data-root refusal wrapping %v", err, tc.want)
			}
			tb, err := reg.GetTenant("vt")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if j, jerr := tb.Barrier().LoadMigrationJournal(ctx); jerr != nil || j != nil {
				t.Fatalf("journal after the refusal = %+v, %v; want none", j, jerr)
			}
			if got := tenantStrategy(t, reg, "vt"); got != seal.StrategyNone {
				t.Fatalf("strategy after the refusal = %q; want none", got)
			}
		})
	}
}

// A store swap failed through the package's fault seam
// (migratefault.SetSwapStoreDir), past the journal's commit, keeps the
// journal committed and the home held, as a failure of the swap itself does.
func TestTenantHostRegistry_MigrateEncryption_SwapFaultSeamKeepsHold(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, _ := migrateTestTenant(t, "vt")
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	holder := &countingHomeHolder{}
	hostReg.SetLocalHomeHolder(holder)
	swapErr := errors.New("injected seam swap failure")
	t.Cleanup(migratefault.SetSwapStoreDir(func(string) error { return swapErr }))

	if err := hostReg.MigrateEncryption(ctx, "vt", passphraseOpts(ctx, seal.MechanismSwap, "seam")); !errors.Is(err, swapErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected seam swap failure", err)
	}
	tb, err := reg.GetTenant("vt")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if j, jerr := tb.Barrier().LoadMigrationJournal(ctx); jerr != nil || j == nil || !j.Committed() {
		t.Fatalf("journal after the seam's swap failure = %+v, %v; want committed", j, jerr)
	}
	if holder.held.Load() != 1 || holder.released.Load() != 0 {
		t.Fatalf("home holds = %d, releases = %d; want the hold kept until recovery",
			holder.held.Load(), holder.released.Load())
	}
}
