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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// A second migration of a tenant is refused while one is running.
func TestTenantHostRegistry_MigrateEncryption_RefusesConcurrentRun(t *testing.T) {
	ctx := context.Background()
	_, hostReg, _ := migrateTestTenant(t, "vt")
	hostReg.migrating.Store("vt", new(byte))
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("concurrent-passphrase")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, seal.ErrMigrationInProgress) {
		t.Fatalf("MigrateEncryption during another run = %v; want ErrMigrationInProgress", err)
	}
	if _, still := hostReg.migrating.Load("vt"); !still {
		t.Fatal("the refused run cleared the running migration's claim")
	}
}

// A migration keeps its exclusive claim through its own Host reattach: a
// second migration of the tenant started once the first has reattached the
// Host under the keyed barrier is refused, and the first reports success.
func TestTenantHostRegistry_MigrateEncryption_ClaimHeldThroughReattach(t *testing.T) {
	ctx := context.Background()
	_, hostReg, _ := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("claim-passphrase")),
	}
	var second error
	ran := false
	hostReg.onMigrationReattached = func(tenantID string) {
		if ran {
			return
		}
		ran = true
		second = hostReg.MigrateEncryption(ctx, tenantID, opts)
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); err != nil {
		t.Fatalf("MigrateEncryption = %v", err)
	}
	if !ran {
		t.Fatal("the migration did not reattach its Host")
	}
	if !errors.Is(second, seal.ErrMigrationInProgress) {
		t.Fatalf("a migration started during the first's reattach = %v; want ErrMigrationInProgress", second)
	}
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services after the migration = %v", err)
	}
}
