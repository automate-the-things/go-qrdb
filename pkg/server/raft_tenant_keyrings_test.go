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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// addBarrierTenant registers and initializes a volume tenant on reg. With
// recovery set its holders are given recovery keys.
func addBarrierTenant(t *testing.T, reg *seal.BarrierRegistry, id string, systemManaged, recovery bool) {
	t.Helper()
	ctx := context.Background()
	alloc, ok := testVolumeAllocators.Load(reg)
	if !ok {
		t.Fatal("the registry was not built by newVolumePooledRegistry")
	}
	sealtest.ReserveVolumeTenant(t, alloc.(volume.Allocator), id)
	_, tb, err := reg.RegisterVolumeTenant(ctx, id, systemManaged)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant(%s): %v", id, err)
	}
	if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant(%s): %v", id, err)
	}
	if recovery {
		giveRecoveryKeys(t, tb)
	}
}

func giveRecoveryKeys(t *testing.T, tb *seal.TenantBarrier) {
	t.Helper()
	dist := sealtest.NewDistributor()
	dist.SetHolders(seal.DomainRecovery, "r1", "r2", "r3")
	tb.Barrier().SetCeremonyDistributor(dist)
	if _, err := tb.Barrier().GenerateRecoveryKeys(context.Background(), 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys(%s): %v", tb.TenantID(), err)
	}
}

// A raft backup carries the recovery keyring of each system-managed tenant
// that has recovery keys. A system-managed tenant without them, unsealed or
// sealed, and a tenant that seals its barrier itself have none to carry.
func TestRaftTenantKeyrings_CarriesOnlyRecoveryKeyrings(t *testing.T) {
	ctx := context.Background()
	if got, err := (RaftTenantKeyrings{}).RaftTenantKeyrings(ctx); err != nil || got != nil {
		t.Fatalf("no registry: %d keyrings, %v; want none", len(got), err)
	}
	reg := newVolumePooledRegistry(t)
	addBarrierTenant(t, reg, "plain", true, false)
	addBarrierTenant(t, reg, "locked", true, false)
	addBarrierTenant(t, reg, "selfm", false, true)
	if err := reg.SealTenant("locked"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	source := RaftTenantKeyrings{Barriers: reg}
	if got, err := source.RaftTenantKeyrings(ctx); err != nil || len(got) != 0 {
		t.Fatalf("no system-managed tenant with recovery keys: %d keyrings, %v; want none", len(got), err)
	}

	for _, id := range []string{"zeta", "auto", "mid"} {
		addBarrierTenant(t, reg, id, true, true)
	}
	got, err := source.RaftTenantKeyrings(ctx)
	if err != nil {
		t.Fatalf("RaftTenantKeyrings: %v", err)
	}
	var ids []string
	for _, k := range got {
		ids = append(ids, k.TenantID)
		if !seal.IsRecoveryKeyring(k.Keyring) {
			t.Errorf("tenant %s carries something else than a recovery keyring", k.TenantID)
		}
	}
	if strings.Join(ids, ",") != "auto,mid,zeta" {
		t.Fatalf("carried tenants = %v; want auto, mid and zeta", ids)
	}
}

// A sealed tenant's recovery keyring cannot be exported. The backup is
// refused and names the tenant; it does not leave the keyring out.
func TestRaftTenantKeyrings_SealedTenantRefused(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	addBarrierTenant(t, reg, "auto", true, true)
	addBarrierTenant(t, reg, "locked", true, true)
	if err := reg.SealTenant("locked"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	got, err := (RaftTenantKeyrings{Barriers: reg}).RaftTenantKeyrings(context.Background())
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || unavailable.TenantID != "locked" || !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("err = %v; want locked's *BackupTenantKeyUnavailableError for a sealed barrier", err)
	}
	if got != nil {
		t.Fatalf("a refused export returned %d keyrings", len(got))
	}
}

var errKeyringStorage = errors.New("test: storage unavailable")

// faultyKeyStore fails the reads the test names.
type faultyKeyStore struct {
	*seal.MemoryBackend
	getFails    string
	existsFails bool
}

func (s *faultyKeyStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.getFails != "" && strings.HasSuffix(key, s.getFails) {
		return nil, errKeyringStorage
	}
	return s.MemoryBackend.Get(ctx, key)
}

func (s *faultyKeyStore) Exists(ctx context.Context, key string) (bool, error) {
	if s.existsFails {
		return false, errKeyringStorage
	}
	return s.MemoryBackend.Exists(ctx, key)
}

// A tenant whose record cannot be read is not taken for one without a
// keyring: neither when the recovery keys cannot be looked up, nor when the
// barrier does not say how it is sealed.
func TestRecoveryKeyringOf_UnreadableRecordRefused(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	open := func(store seal.StorageBackend) *seal.TenantBarrier {
		t.Helper()
		strategy, err := seal.NewSoftwareStrategy(ctx, []byte("keyring-test"))
		if err != nil {
			t.Fatalf("NewSoftwareStrategy: %v", err)
		}
		tb, err := seal.NewTenantBarrier("acme", volTestLogger(), store,
			seal.BarrierConfig{RootKeyPath: "the-root-key"}, strategy)
		if err != nil {
			t.Fatalf("NewTenantBarrier: %v", err)
		}
		return tb
	}
	if got, err := recoveryKeyringOf(ctx, open(mem)); err != nil || got != nil {
		t.Fatalf("a barrier that was never initialized: %d bytes, %v; want nothing to carry", len(got), err)
	}
	tb := open(mem)
	if err := tb.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	giveRecoveryKeys(t, tb)

	_, err := recoveryKeyringOf(ctx, open(&faultyKeyStore{MemoryBackend: mem, getFails: "the-root-key", existsFails: true}))
	if !errors.Is(err, errKeyringStorage) {
		t.Fatalf("recovery keys unreadable: err = %v; want the storage error", err)
	}
	_, err = recoveryKeyringOf(ctx, open(&faultyKeyStore{MemoryBackend: mem, getFails: "the-root-key"}))
	if !errors.Is(err, errStrategyUnknown) {
		t.Fatalf("strategy unreadable: err = %v; want errStrategyUnknown", err)
	}
}
