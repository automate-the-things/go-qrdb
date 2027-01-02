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
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

func TestTenantHostError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("disk full")
	e := &TenantHostError{TenantID: "acme", Op: "build", Err: inner}

	const want = "server: tenant host build for tenant acme: disk full"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}

	// Unwrap exposes the cause for errors.Is/As.
	if !errors.Is(e, inner) {
		t.Errorf("errors.Is(e, inner) = false, want true")
	}
	if e.Unwrap() != inner {
		t.Errorf("Unwrap() = %v, want %v", e.Unwrap(), inner)
	}
}

func TestVolumeReattachError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("boom")
	e := &VolumeReattachError{TenantID: "acme", Err: inner}
	const want = "server: re-attach volume tenant acme: boom"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if e.Unwrap() != inner {
		t.Error("Unwrap did not return the wrapped error")
	}
}

func TestRaftReattachError_WithDatabase(t *testing.T) {
	inner := errors.New("boom")
	e := &RaftReattachError{TenantID: "acme", Database: "app", Err: inner}
	const want = "server: re-attach raft tenant acme/app: boom"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if e.Unwrap() != inner {
		t.Error("Unwrap did not return the wrapped error")
	}
}

func TestRaftReattachError_WithoutDatabase(t *testing.T) {
	inner := errors.New("boom")
	e := &RaftReattachError{TenantID: "acme", Err: inner}
	const want = "server: re-attach raft tenant acme: boom"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestTenantHostSentinelErrors(t *testing.T) {
	// The package-level sentinels carry stable, distinct messages.
	cases := []struct {
		err  error
		want string
	}{
		{ErrTenantHostUnavailable, "server: tenant host registry not configured"},
		{ErrTenantDataRootUnset, "server: tenant data root is unset"},
		{ErrTenantShardNoLeader, "server: tenant shard did not elect a leader"},
	}
	for _, c := range cases {
		if c.err.Error() != c.want {
			t.Errorf("sentinel = %q, want %q", c.err.Error(), c.want)
		}
	}
}

// servicesDuringCloseBarriers is a MoveBarriers double that, inside the
// move's close (after the Host was evicted, before the barrier closes), runs
// the Services call a concurrent request would make, so the race the move
// hold closes is exercised deterministically.
type servicesDuringCloseBarriers struct {
	hosts *TenantHostRegistry
	reg   *seal.BarrierRegistry
	err   error
}

func (b *servicesDuringCloseBarriers) CloseVolumeTenant(ctx context.Context, tenantID string) error {
	_, b.err = b.hosts.Services(ctx, tenantID)
	return b.reg.CloseVolumeTenant(ctx, tenantID)
}

func (b *servicesDuringCloseBarriers) ReopenVolumeTenant(ctx context.Context, tenantID string) error {
	return b.reg.ReopenVolumeTenant(ctx, tenantID)
}

// TestTenantHostRegistry_MoveHoldRefusesServices: while a move step holds a
// tenant, Services neither creates nor caches a Host and returns the
// retryable ErrTenantMoveInProgress; the move's own reopen (Attach) still
// builds it, and Services serves again once the hold is released.
func TestTenantHostRegistry_MoveHoldRefusesServices(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	// A system-managed tenant: the move's reopen unseals it again.
	allocVal, _ := testVolumeAllocators.Load(reg)
	sealtest.ReserveVolumeTenant(t, allocVal.(volume.Allocator), "vt")
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vt", true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "vt", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}

	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services before the move: %v", err)
	}

	barriers := &servicesDuringCloseBarriers{hosts: hostReg, reg: reg}
	closer, err := NewMoveStoreCloser(nil, barriers, nil, 0, WithMoveTenantHosts(hostReg))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	hostReg.SetMoveHold(closer)

	if err := closer.CloseTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("CloseTenantStores: %v", err)
	}
	if !errors.Is(barriers.err, ErrTenantMoveInProgress) {
		t.Fatalf("Services during the close = %v, want ErrTenantMoveInProgress", barriers.err)
	}
	if hostReg.Started("vt") {
		t.Fatal("Services during the close created and cached a Host")
	}
	if _, err := hostReg.Services(ctx, "vt"); !errors.Is(err, ErrTenantMoveInProgress) {
		t.Fatalf("Services while held = %v, want ErrTenantMoveInProgress", err)
	}
	if hostReg.Started("vt") {
		t.Fatal("Services while held cached a Host")
	}

	if err := closer.OpenTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("OpenTenantStores: %v", err)
	}
	if !hostReg.Started("vt") {
		t.Fatal("the move's reopen did not attach the Host")
	}
	if closer.HoldsTenant("vt") {
		t.Fatal("the hold outlived the reopen")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after the move = %v, %v", svcs, err)
	}
}

// TestMoveStoreCloser_SelfManagedTenantAwaitsUnseal: moving an active
// self-managed tenant reopens its barrier sealed. The reopen completes at
// once (no Attach on the sealed barrier, so no retries), and the tenant
// serves once its administrator unseals it.
func TestMoveStoreCloser_SelfManagedTenantAwaitsUnseal(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	allocVal, _ := testVolumeAllocators.Load(reg)
	sealtest.ReserveVolumeTenant(t, allocVal.(volume.Allocator), "vt")
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vt", false); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte("self-managed-pass-0123"))
	if err := reg.InitializeTenant(ctx, "vt", creds); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if reg.TenantBarrierSealed("vt") {
		if err := reg.UnsealTenant(ctx, "vt", creds); err != nil {
			t.Fatalf("UnsealTenant before the move: %v", err)
		}
	}

	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services before the move: %v", err)
	}
	closer, err := NewMoveStoreCloser(nil, reg, nil, 0, WithMoveTenantHosts(hostReg))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	hostReg.SetMoveHold(closer)

	if err := closer.CloseTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("CloseTenantStores: %v", err)
	}
	// The reopen is not done while the barrier stays sealed: the settle
	// that called it waits, and the tenant stays pending.
	var sealedErr *volume.TenantSealedError
	if err := closer.OpenTenantStores(ctx, "vt"); !errors.As(err, &sealedErr) {
		t.Fatalf("OpenTenantStores of a sealed self-managed tenant = %v, want *volume.TenantSealedError (awaits unseal)", err)
	}
	if got := closer.PendingReopen(); len(got) != 1 || got[0] != "vt" {
		t.Fatalf("pending = %v, want [vt]", got)
	}
	if closer.HoldsTenant("vt") {
		t.Fatal("the hold outlived the reopen")
	}
	if !reg.TenantBarrierSealed("vt") {
		t.Fatal("the self-managed barrier was unsealed without its credentials")
	}
	if hostReg.Started("vt") {
		t.Fatal("the reopen attached a Host on a sealed barrier")
	}

	if err := reg.UnsealTenant(ctx, "vt", creds); err != nil {
		t.Fatalf("administrator UnsealTenant: %v", err)
	}
	// The retry once the barrier serves attaches the Host and finishes.
	if err := closer.RetryReopen(ctx, "vt"); err != nil {
		t.Fatalf("RetryReopen after the unseal: %v", err)
	}
	if got := closer.PendingReopen(); len(got) != 0 {
		t.Fatalf("pending after the unseal = %v", got)
	}
	if !hostReg.Started("vt") {
		t.Fatal("the retry after the unseal attached no Host")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after unseal = %v, %v", svcs, err)
	}
}

func TestBuildTenantRaftConfigs_AppliesTransportlessTunings(t *testing.T) {
	hostCfg, shardCfg := buildTenantRaftConfigs(t.TempDir(), qrdbconfig.RaftConfig{})

	if hostCfg.RTTMillisecond != cluster.TransportlessRTTMillisecond {
		t.Errorf("RTTMillisecond = %d, want %d",
			hostCfg.RTTMillisecond, cluster.TransportlessRTTMillisecond)
	}
	if shardCfg.ElectionRTT != cluster.SingleNodeElectionRTT {
		t.Errorf("ElectionRTT = %d, want %d",
			shardCfg.ElectionRTT, cluster.SingleNodeElectionRTT)
	}
}

func TestBuildTenantRaftConfigs_RootsStateUnderDatabases(t *testing.T) {
	root := t.TempDir()

	hostCfg, shardCfg := buildTenantRaftConfigs(root, qrdbconfig.RaftConfig{})

	hostRoot := filepath.Join(root, "databases")
	if want := filepath.Join(hostRoot, "wal"); hostCfg.WALDir != want {
		t.Errorf("WALDir = %q, want %q", hostCfg.WALDir, want)
	}
	if want := filepath.Join(hostRoot, "nodehost"); hostCfg.NodeHostDir != want {
		t.Errorf("NodeHostDir = %q, want %q", hostCfg.NodeHostDir, want)
	}
	if shardCfg.ShardID != tenantHostShardID {
		t.Errorf("ShardID = %d, want %d", shardCfg.ShardID, tenantHostShardID)
	}
	if shardCfg.ReplicaID != 1 {
		t.Errorf("ReplicaID = %d, want 1", shardCfg.ReplicaID)
	}
}

func TestBuildTenantRaftConfigs_PassQuicraftValidation(t *testing.T) {
	hostCfg, shardCfg := buildTenantRaftConfigs(t.TempDir(), qrdbconfig.RaftConfig{})

	hostCfg.TransportConfig.TransportDisabled = true // models WithoutTransport
	hostCfg.SetDefaults()
	if err := hostCfg.Validate(); err != nil {
		t.Errorf("HostConfig.Validate(): %v", err)
	}

	shardCfg.SetDefaults()
	if err := shardCfg.Validate(); err != nil {
		t.Errorf("Config.Validate(): %v", err)
	}
}
