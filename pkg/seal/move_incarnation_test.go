// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package seal_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestVolumeMoveKeepsTheIncarnation: a volume-pool move closes the tenant
// and reattaches it -- the same tenant, so handles retained before the move
// (bound by SameIncarnation) must reach the reattached barrier. A tenant
// destroyed in the middle of a move and created again is a new incarnation.
func TestVolumeMoveKeepsTheIncarnation(t *testing.T) {
	ctx := context.Background()
	system, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	reg, _, alloc := sealtest.PooledRegistry(t, system)
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	_, before, err := reg.RegisterVolumeTenant(ctx, "vt", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}

	if err := reg.CloseVolumeTenant(ctx, "vt"); err != nil {
		t.Fatalf("CloseVolumeTenant: %v", err)
	}
	if err := reg.ReopenVolumeTenant(ctx, "vt"); err != nil {
		t.Fatalf("ReopenVolumeTenant: %v", err)
	}
	_, after, ok := reg.VolumeTenantDataRoot("vt")
	if !ok || after == before {
		t.Fatalf("reattached barrier = %v (registered %v); want a new barrier", after, ok)
	}
	if !homecoord.SameIncarnation(before, after) || !homecoord.SameIncarnation(after, before) {
		t.Fatal("a volume-pool move made the tenant a new incarnation: retained handles are invalidated")
	}

	if err := reg.CloseVolumeTenant(ctx, "vt"); err != nil {
		t.Fatalf("CloseVolumeTenant again: %v", err)
	}
	// The closed tenant is not registered here: DestroyTenant removes its
	// records and directory and reports it was not registered.
	if err := reg.DestroyTenant(ctx, "vt"); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("DestroyTenant: %v", err)
	}
	if err := reg.ReopenVolumeTenant(ctx, "vt"); err == nil {
		// The destroyed tenant's records are gone; a reattach may not find
		// it. Either way the incarnation below must be new.
		_ = reg.UnregisterTenant("vt")
	}
	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	_, again, err := reg.RegisterVolumeTenant(ctx, "vt", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant after destroy: %v", err)
	}
	if homecoord.SameIncarnation(again, before) {
		t.Fatal("a tenant destroyed during a move and created again shares the destroyed incarnation")
	}
}
