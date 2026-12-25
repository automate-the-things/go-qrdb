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
