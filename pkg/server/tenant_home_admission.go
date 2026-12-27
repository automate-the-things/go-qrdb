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
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A standalone tenant's home store (tenant.LocalHomes) is its barrier's own
// backend: it has no Host or raft shard MigrateEncryption can stop, so the
// registry admits its operations against the same migrating guard Services
// reads, and MigrateEncryption drains the admitted ones before it touches the
// barrier. A home-store operation therefore either completes before the
// migration re-encrypts the home records, or is refused with the retryable
// ErrTenantMigrationInProgress and, retried after the migration, runs under
// the keyed barrier.

// Compile-time interface checks.
var (
	_ tenant.HomeAdmission = (*TenantHostRegistry)(nil)
	_ tenant.HomeAdmission = (*TenantHostRegistryHolder)(nil)
)

// homeOpGate counts one tenant's admitted home-store operations.
type homeOpGate struct {
	mu       sync.Mutex
	inflight int
	// idle, when non-nil, is closed when inflight next reaches zero; a drain
	// waiting on the tenant creates it.
	idle chan struct{}
}

// release ends one admitted operation.
func (g *homeOpGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inflight--
	if g.inflight == 0 && g.idle != nil {
		close(g.idle)
		g.idle = nil
	}
}

// homeOpGate returns tenantID's gate, creating it on first use. op names the
// caller in the TenantHostError wrapping ErrHomeOpGateInvalid it returns when
// the value held for tenantID is not a *homeOpGate.
func (r *TenantHostRegistry) homeOpGate(tenantID, op string) (*homeOpGate, error) {
	v, ok := r.homeOps.Load(tenantID)
	if !ok {
		v, _ = r.homeOps.LoadOrStore(tenantID, &homeOpGate{})
	}
	g, ok := v.(*homeOpGate)
	if !ok {
		return nil, &TenantHostError{TenantID: tenantID, Op: op, Err: ErrHomeOpGateInvalid}
	}
	return g, nil
}

// AdmitHome implements tenant.HomeAdmission. It refuses an operation on
// tenantID's home store while the tenant's encryption migration runs, with
// the TenantHostError wrapping ErrTenantMigrationInProgress that Services
// returns in the same window, and while a backup holds the tenant write
// fence, reads included, with the one wrapping ErrTenantBackupInProgress; it
// otherwise counts the operation in flight until its release. It refuses with ErrHomeOpGateInvalid when the tenant's gate
// cannot be read. A nil registry admits every operation.
func (r *TenantHostRegistry) AdmitHome(tenantID string) (func(), error) {
	if r == nil {
		return func() {}, nil
	}
	g, err := r.homeOpGate(tenantID, "home")
	if err != nil {
		return nil, err
	}
	written, ok := r.writes.admit()
	if !ok {
		return nil, &TenantHostError{TenantID: tenantID, Op: "home", Err: ErrTenantBackupInProgress}
	}
	g.mu.Lock()
	if _, fenced := r.migrating.Load(tenantID); fenced {
		g.mu.Unlock()
		written()
		return nil, &TenantHostError{TenantID: tenantID, Op: "home", Err: ErrTenantMigrationInProgress}
	}
	g.inflight++
	g.mu.Unlock()
	return sync.OnceFunc(func() {
		g.release()
		written()
	}), nil
}

// LocalHomeHolder closes a standalone tenant's home and keeps it closed
// until the returned release runs (lifecycle.LocalTenantHomes): an encryption
// migration holds the home while it re-encrypts the home's files, so neither
// a request nor the barrier's unseal reopens it under the old key. storeDir
// is the directory of the home's store to re-encrypt, read once the home is
// held ("" when the tenant has no home); a home that cannot be re-encrypted
// is refused with an error and not held.
type LocalHomeHolder interface {
	HoldHome(tenantID string) (storeDir string, release func(), err error)
}

// SetLocalHomeHolder sets the holder of the node's standalone homes, which
// MigrateEncryption closes and re-encrypts with the tenant's other stores.
// A nil registry, which admits every home operation, has no migration to
// hold homes for, so it ignores the holder.
func (r *TenantHostRegistry) SetLocalHomeHolder(h LocalHomeHolder) {
	if r == nil {
		return
	}
	r.localHomesMu.Lock()
	defer r.localHomesMu.Unlock()
	r.localHomes = h
}

// holdLocalHome closes tenantID's standalone home until release runs and
// returns the directory of its store to re-encrypt; with no holder set it
// holds nothing and reports no store.
func (r *TenantHostRegistry) holdLocalHome(tenantID string) (string, func(), error) {
	r.localHomesMu.Lock()
	h := r.localHomes
	r.localHomesMu.Unlock()
	if h == nil {
		return "", func() {}, nil
	}
	return h.HoldHome(tenantID)
}

// drainHomeOps waits until no home-store operation of tenantID is in flight.
// The caller has already set the tenant's migrating guard, so AdmitHome
// admits none after the count is read and the wait is bounded by the
// operations already running. It returns the TenantHostError wrapping
// ctx's error when ctx ends first, and the one wrapping ErrHomeOpGateInvalid
// when the tenant's gate cannot be read.
func (r *TenantHostRegistry) drainHomeOps(ctx context.Context, tenantID string) error {
	g, err := r.homeOpGate(tenantID, "migrate-drain-home")
	if err != nil {
		return err
	}
	g.mu.Lock()
	if g.inflight == 0 {
		g.mu.Unlock()
		return nil
	}
	if g.idle == nil {
		g.idle = make(chan struct{})
	}
	idle := g.idle
	g.mu.Unlock()
	if r.onHomeDrainWait != nil {
		r.onHomeDrainWait(tenantID)
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return &TenantHostError{TenantID: tenantID, Op: "migrate-drain-home", Err: ctx.Err()}
	}
}

// AdmitHome implements tenant.HomeAdmission over the registry h holds when
// the operation is admitted. Before a registry is stored, no migration can
// run, so every operation is admitted.
func (h *TenantHostRegistryHolder) AdmitHome(tenantID string) (func(), error) {
	return h.Load().AdmitHome(tenantID)
}

// SetLocalHomeHolder sets the holder of the node's standalone homes on the
// registry h holds, and on every registry Store publishes later: a composer
// attaches the homes before BuildTenantInfra builds the registry, and an
// encryption migration must still close a tenant's home before it recodes
// the home's files.
func (h *TenantHostRegistryHolder) SetLocalHomeHolder(homes LocalHomeHolder) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.localHomes = homes
	if r := h.p.Load(); r != nil {
		r.SetLocalHomeHolder(homes)
	}
}
