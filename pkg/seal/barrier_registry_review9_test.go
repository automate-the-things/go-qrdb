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
	"context"
	"encoding/json"
	"errors"
	"testing"
)

// getFaultBackend fails every Get of failKey with err.
type getFaultBackend struct {
	StorageBackend
	failKey string
	err     error
}

func (b *getFaultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if key == b.failKey {
		return nil, b.err
	}
	return b.StorageBackend.Get(ctx, key)
}

// putSealedStrategy writes a root-key envelope naming id at path.
func putSealedStrategy(t *testing.T, b StorageBackend, path string, id StrategyID) {
	t.Helper()
	blob, err := json.Marshal(map[string]any{"strategy": id})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := b.Put(context.Background(), path, blob); err != nil {
		t.Fatalf("Put(%s): %v", path, err)
	}
}

func strategyIDs(strategies []SealingStrategy) []StrategyID {
	ids := make([]StrategyID, 0, len(strategies))
	for _, st := range strategies {
		ids = append(ids, st.ID())
	}
	return ids
}

func hasStrategy(strategies []SealingStrategy, id StrategyID) bool {
	for _, st := range strategies {
		if st.ID() == id {
			return true
		}
	}
	return false
}

// A persisted none root key does not add the none strategy to a
// registration that does not configure it: the tenant cannot be unsealed
// without credentials or serve plaintext writes (#2615 review 9).
func TestWithPersistedStrategy_NoneNeverAdded(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	putSealedStrategy(t, mem, "root-key", StrategyNone)
	configured := []SealingStrategy{NewDeferredSoftwareStrategy()}
	got, err := withPersistedStrategy(ctx, mem, "root-key", configured)
	if err != nil {
		t.Fatalf("withPersistedStrategy: %v", err)
	}
	if hasStrategy(got, StrategyNone) {
		t.Fatalf("strategies = %v; want none not added", strategyIDs(got))
	}
	// A registration that configures none keeps it.
	got, err = withPersistedStrategy(ctx, mem, "root-key", []SealingStrategy{NewNoneStrategy()})
	if err != nil || !hasStrategy(got, StrategyNone) {
		t.Fatalf("configured none = %v, %v; want kept", strategyIDs(got), err)
	}
}

// A persisted passphrase root key adds the passphrase strategy, so the
// tenant's ordinary unseal finds it.
func TestWithPersistedStrategy_PassphraseAdded(t *testing.T) {
	mem := NewMemoryBackend()
	putSealedStrategy(t, mem, "root-key", StrategyPassphrase)
	got, err := withPersistedStrategy(context.Background(), mem, "root-key", []SealingStrategy{NewNoneStrategy()})
	if err != nil {
		t.Fatalf("withPersistedStrategy: %v", err)
	}
	if !hasStrategy(got, StrategyPassphrase) {
		t.Fatalf("strategies = %v; want passphrase added", strategyIDs(got))
	}
}

// An absent root key (an uninitialized tenant) adds nothing and is no error.
func TestWithPersistedStrategy_AbsentKeyAddsNothing(t *testing.T) {
	configured := []SealingStrategy{NewDeferredSoftwareStrategy()}
	got, err := withPersistedStrategy(context.Background(), NewMemoryBackend(), "root-key", configured)
	if err != nil || len(got) != 1 {
		t.Fatalf("absent root key = %v, %v; want the configured strategies, no error", strategyIDs(got), err)
	}
}

// A root key that cannot be read, or read but not decoded, fails the
// lookup: the barrier must not be published with only its defaults.
func TestWithPersistedStrategy_ReadAndDecodeFailuresRefused(t *testing.T) {
	ctx := context.Background()
	readErr := errors.New("injected root-key read failure")
	mem := NewMemoryBackend()
	putSealedStrategy(t, mem, "root-key", StrategyPassphrase)
	faulty := &getFaultBackend{StorageBackend: mem, failKey: "root-key", err: readErr}
	if got, err := withPersistedStrategy(ctx, faulty, "root-key", nil); !errors.Is(err, readErr) || errors.Is(err, ErrCorruptRootKey) || got != nil {
		t.Fatalf("read failure = %v, %v; want the read error and no strategies", strategyIDs(got), err)
	}
	if err := mem.Put(ctx, "root-key", []byte("{not json")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := withPersistedStrategy(ctx, mem, "root-key", nil); !errors.Is(err, ErrCorruptRootKey) || got != nil {
		t.Fatalf("undecodable root key = %v, %v; want ErrCorruptRootKey", strategyIDs(got), err)
	}
}

// A move's close waits for a registration of the tenant running now: it
// cannot set its hold, and remove the barrier, while a registration that
// saw no hold is still registering (#2615 review 9, finding 9).
func TestCloseVolumeTenant_WaitsForRunningRegistration(t *testing.T) {
	parallelUnderFIPS(t)
	reg, _, _ := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	reserveVolumeTenant(t, reg, "vol-close")
	var closeDuring error
	reg.Attach(WithMigrationRecoverer(func(context.Context, StorageBackend, string) error {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		closeDuring = reg.CloseVolumeTenant(cctx, "vol-close")
		return nil
	}))
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vol-close", true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if !errors.Is(closeDuring, context.Canceled) {
		t.Fatalf("CloseVolumeTenant during the registration = %v; want it to wait (context.Canceled)", closeDuring)
	}
	if _, err := reg.GetTenant("vol-close"); err != nil {
		t.Fatalf("the registration did not complete: %v", err)
	}
	reg.Attach(WithMigrationRecoverer(nil))
	if err := reg.CloseVolumeTenant(ctx, "vol-close"); err != nil {
		t.Fatalf("CloseVolumeTenant: %v", err)
	}
	var held *TenantMoveHeldError
	if _, err := reg.RegisterTenantDefault("vol-close"); !errors.As(err, &held) {
		t.Fatalf("RegisterTenantDefault after the close = %v; want *TenantMoveHeldError", err)
	}
}

// The move's reopen takes a tenant whose posture record does not decode for a
// self-managed one: it is registered again, sealed.
func TestReopenVolumeTenant_InvalidPostureStaysSealed(t *testing.T) {
	parallelUnderFIPS(t)
	reg, _, _ := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	const tenantID = "vol-reopen-posture"
	reserveVolumeTenant(t, reg, tenantID)
	if _, _, err := reg.RegisterVolumeTenant(ctx, tenantID, true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, tenantID, Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if err := reg.CloseVolumeTenant(ctx, tenantID); err != nil {
		t.Fatalf("CloseVolumeTenant: %v", err)
	}
	if err := reg.SystemBarrier().Put(ctx, tenantBarrierPostureStorePrefix+tenantID, []byte("}{")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := reg.ReopenVolumeTenant(ctx, tenantID); err != nil {
		t.Fatalf("ReopenVolumeTenant: %v", err)
	}
	if tb, err := reg.GetTenant(tenantID); err != nil || !tb.IsSealed() {
		t.Fatalf("GetTenant = %v; want the tenant registered and sealed", err)
	}
}

// While a move holds a tenant, a reattach that is not the move's own reopen
// -- a restore over the source directory -- is refused and inherits
// nothing; the move's reopen keeps the incarnation (#2615 review 9,
// finding 9).
func TestReattachVolumeTenant_RefusedDuringMoveHold(t *testing.T) {
	parallelUnderFIPS(t)
	reg, _, _ := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	reserveVolumeTenant(t, reg, "vol-reattach")
	_, before, err := reg.RegisterVolumeTenant(ctx, "vol-reattach", true)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "vol-reattach", Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if err := reg.CloseVolumeTenant(ctx, "vol-reattach"); err != nil {
		t.Fatalf("CloseVolumeTenant: %v", err)
	}
	var held *TenantMoveHeldError
	if _, tb, err := reg.ReattachVolumeTenant(ctx, "vol-reattach", true); !errors.As(err, &held) {
		if tb != nil && sameIncarnation(before, tb) {
			t.Fatal("a reattach outside the move inherited the moved tenant's incarnation")
		}
		t.Fatalf("ReattachVolumeTenant during a move hold = %v, want *TenantMoveHeldError", err)
	}
	if err := reg.ReopenVolumeTenant(ctx, "vol-reattach"); err != nil {
		t.Fatalf("ReopenVolumeTenant: %v", err)
	}
	after, err := reg.GetTenant("vol-reattach")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if !sameIncarnation(before, after) {
		t.Fatal("the move's own reopen did not keep the tenant's incarnation")
	}
}

// A key delivered while a placement registration of the tenant runs is
// never answered with ErrTenantAlreadyExists, which the key plane
// acknowledges as a key installed: the import waits for the registration
// and stores the blob in the barrier it registered (#2615 review 9).
func TestImportTenant_WaitsForRunningRegistration(t *testing.T) {
	ctx := context.Background()
	reg, _, _ := newPooledRegistry(t)
	initSystemBarrierForImport(t, reg)
	reserveTestVolumeTenant(t, reg, "race-tenant")
	blob := buildValidSealedBlob(t)
	var during error
	imported := make(chan error, 1)
	var importedTB *TenantBarrier
	reg.Attach(WithMigrationRecoverer(func(context.Context, StorageBackend, string) error {
		// An import that cannot wait reports its context, not a key
		// already installed.
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		_, during = reg.ImportTenant(cctx, "race-tenant", blob)
		go func() {
			tb, err := reg.ImportTenant(ctx, "race-tenant", blob)
			importedTB = tb
			imported <- err
		}()
		return nil
	}))
	_, shell, err := reg.RegisterVolumeTenant(ctx, "race-tenant", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if errors.Is(during, ErrTenantAlreadyExists) || !errors.Is(during, context.Canceled) {
		t.Fatalf("ImportTenant during the registration = %v; want context.Canceled, never ErrTenantAlreadyExists", during)
	}
	if err := <-imported; err != nil {
		t.Fatalf("ImportTenant racing the registration: %v", err)
	}
	if importedTB != shell {
		t.Fatal("the import did not store the key in the barrier the registration published")
	}
	if initialized, err := shell.Barrier().Initialized(ctx); err != nil || !initialized {
		t.Fatalf("the registered barrier holds no key after the import: initialized=%v err=%v", initialized, err)
	}
}
