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

package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// countingHomeHolder holds no home and counts the releases of its holds.
type countingHomeHolder struct{ held, released atomic.Int32 }

func (h *countingHomeHolder) HoldHome(string) (string, func(), error) {
	h.held.Add(1)
	return "", func() { h.released.Add(1) }, nil
}

// A store swap that fails after the journal is committed leaves the
// migration to the journal's recovery, which rolls it forward with the
// staging root key: the failed run keeps that key, and keeps the tenant's
// home held closed, since its files may already be under the staging key.
func TestTenantHostRegistry_MigrateEncryption_PostCommitSwapFailureKeepsRecoveryKey(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, _ := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	holder := &countingHomeHolder{}
	hostReg.SetLocalHomeHolder(holder)
	swapErr := errors.New("injected swap failure")
	hostReg.swapStoreDir = func(string) error { return swapErr }

	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("post-commit-swap")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, swapErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected swap failure", err)
	}

	tb, err := reg.GetTenant("vt")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	b := tb.Barrier()
	j, err := b.LoadMigrationJournal(ctx)
	if err != nil || j == nil || !j.Committed() {
		t.Fatalf("journal after the failed swap = %+v, %v; want a committed journal", j, err)
	}
	ok, err := b.Exists(ctx, j.StagingRootKeyPath)
	if err != nil || !ok {
		t.Fatalf("staging root key %q after the failed swap: exists=%v, %v; want kept for recovery",
			j.StagingRootKeyPath, ok, err)
	}
	if holder.held.Load() != 1 || holder.released.Load() != 0 {
		t.Fatalf("home holds = %d, releases = %d; want the hold kept until recovery",
			holder.held.Load(), holder.released.Load())
	}
}
