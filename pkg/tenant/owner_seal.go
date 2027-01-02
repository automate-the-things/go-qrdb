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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"time"
	"weak"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ---------------------------------------------------------------------------
// The owner-seal record (plan 2574 slice 2).
//
// After a restart a barrier its owner sealed and one the restart sealed look
// the same, and a barrier with a key reference is unsealed by nobody's call
// (barrier_provider_unseal.go). Where no cluster seal record says so, the
// owner's seal is therefore recorded in this node's own system store before
// the barrier is sealed, and only an authorized unseal, by the owner or the
// holders' quorum, removes it. While it is there, or cannot be read, neither
// the unattended unseal nor the node unseal opens the barrier.
// ---------------------------------------------------------------------------

// ownerSealPrefix is the key prefix of the owner-seal records. Like
// barrierKeyRefMarkerPrefix it is a sibling of metadataPrefix under "__sys:":
// ListTenants never returns a record, and no user-facing KV call reaches one.
const ownerSealPrefix = "__sys:tenants-owner-sealed/"

// errOwnerSealUndecodable is an owner-seal record that is present but does
// not decode. It keeps the barrier sealed.
var errOwnerSealUndecodable = errors.New("tenant: owner-seal record cannot be decoded")

// ownerSealRecord says who sealed the barrier, and when.
type ownerSealRecord struct {
	Principal       string    `json:"principal"`
	PrincipalTenant string    `json:"principal_tenant"`
	SealedAt        time.Time `json:"sealed_at"`
}

func ownerSealKey(tenantID string) string { return ownerSealPrefix + tenantID }

// ownerIntents orders, per tenant, the owner's seal, an authorized unseal and
// the point where an unattended unseal applies a released key. The zero value
// is ready to use. Every service over one registry shares one (intentsOf).
type ownerIntents struct {
	// locks is the owner lock. It is taken before the init lock and before
	// the registry's own locks, never after either.
	locks keyedLock

	mu sync.Mutex
	// seals counts each tenant's owner seals: an unattended unseal applies
	// nothing when the count moved while the provider was asked.
	seals map[string]uint64
}

// registryIntents holds each live registry's ownerIntents, keyed by a weak
// pointer to the registry; an entry goes when its registry does.
var registryIntents = struct {
	mu   sync.Mutex
	held map[weak.Pointer[seal.BarrierRegistry]]*ownerIntents
}{held: make(map[weak.Pointer[seal.BarrierRegistry]]*ownerIntents)}

// intentsOf returns the owner intents of registry's barriers. A node has more
// than one tenant service over the same registry -- one serves while the node
// barrier is sealed, another once it is open -- and all of them watch its
// barriers open, so a lock of each service's own would order nothing.
func intentsOf(registry *seal.BarrierRegistry) *ownerIntents {
	key := weak.Make(registry)
	registryIntents.mu.Lock()
	defer registryIntents.mu.Unlock()
	if o, ok := registryIntents.held[key]; ok {
		return o
	}
	o := &ownerIntents{}
	registryIntents.held[key] = o
	runtime.AddCleanup(registry, forgetIntents, key)
	return o
}

// forgetIntents drops the entry of a registry that is gone.
func forgetIntents(key weak.Pointer[seal.BarrierRegistry]) {
	registryIntents.mu.Lock()
	defer registryIntents.mu.Unlock()
	delete(registryIntents.held, key)
}

// lock takes tenantID's owner lock and returns its release.
func (o *ownerIntents) lock(tenantID string) func() { return o.locks.lock(tenantID) }

// generation is tenantID's count of owner seals.
func (o *ownerIntents) generation(tenantID string) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.seals[tenantID]
}

// sealed counts one owner seal of tenantID.
func (o *ownerIntents) sealed(tenantID string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.seals == nil {
		o.seals = make(map[string]uint64)
	}
	o.seals[tenantID]++
}

// recordOwnerSeal writes tenantID's owner-seal record. A barrier this node
// does not hold is an error, and one with no key yet has nothing to keep
// sealed: neither leaves a record. The owner lock is held.
func (s *TenantService) recordOwnerSeal(ctx context.Context, tenantID string) error {
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return err
	}
	if requireNoRootKey(ctx, tenantID, tb) == nil {
		return nil
	}
	by := clusterseal.PrincipalFrom(ctx)
	data, err := json.Marshal(ownerSealRecord{
		Principal:       by.Name,
		PrincipalTenant: by.Tenant,
		SealedAt:        time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	if err := s.keyRefMarkers.Put(ctx, ownerSealKey(tenantID), data); err != nil {
		return newStoreError("owner-seal-put", err)
	}
	return nil
}

// ownerSealed reports whether tenantID's owner sealed its barrier on this
// node and has not unsealed it since. A record that cannot be read or decoded
// is an error: the caller keeps the barrier sealed.
func (s *TenantService) ownerSealed(ctx context.Context, tenantID string) (bool, error) {
	data, err := s.keyRefMarkers.Get(ctx, ownerSealKey(tenantID))
	switch {
	case isAbsent(err):
		return false, nil
	case err != nil:
		return false, &BarrierError{TenantID: tenantID, Op: "owner-seal record", Err: newStoreError("owner-seal-get", err)}
	}
	var rec ownerSealRecord
	if err := json.Unmarshal(data, &rec); err != nil || rec.SealedAt.IsZero() {
		return false, &BarrierError{TenantID: tenantID, Op: "owner-seal record", Err: errOwnerSealUndecodable}
	}
	return true, nil
}

// removeOwnerSeal deletes tenantID's owner-seal record. An absent one is
// removed already and writes nothing; one that cannot be read is deleted all
// the same, as what it says no longer matters.
func (s *TenantService) removeOwnerSeal(ctx context.Context, tenantID string) error {
	key := ownerSealKey(tenantID)
	if _, err := s.keyRefMarkers.Get(ctx, key); isAbsent(err) {
		return nil
	}
	if err := s.keyRefMarkers.Delete(ctx, key); err != nil && !isAbsent(err) {
		return newStoreError("owner-seal-delete", err)
	}
	return nil
}

// forgetOwnerSeal removes what a retired tenant's owner seals left behind.
func (s *TenantService) forgetOwnerSeal(ctx context.Context, tenantID string) error {
	defer s.ownerIntents.lock(tenantID)()
	return s.removeOwnerSeal(ctx, tenantID)
}

// staysSealed is this node's tenant unseal gate (seal.WithTenantUnsealGate):
// the node unseal leaves a tenant sealed when its cluster seal record refuses
// it, or its owner sealed it here, or its owner-seal record cannot be read.
// It runs under the registry's seal lock, so it takes no owner lock.
func (s *TenantService) staysSealed(tenantID string) bool {
	if s.clusterSealRefuses(tenantID) {
		return true
	}
	sealed, err := s.ownerSealed(context.Background(), tenantID)
	if err != nil {
		s.logger.Warn("tenant barrier stays sealed: its owner-seal record cannot be read",
			slog.String("tenant_id", tenantID), slog.Any("error", err))
	}
	return sealed || err != nil
}

// clusterSealRefuses reports whether tenantID's cluster seal record refuses
// an unseal nobody authorized; false without a cluster sealer.
func (s *TenantService) clusterSealRefuses(tenantID string) bool {
	return s.sealer != nil && s.sealer.Refuses(clusterseal.TenantBarrier(tenantID))
}

// keepOwnerSeal runs whenever one of the registry's tenant barriers opens
// (seal.BarrierRegistry.OnTenantUnsealed). A barrier whose owner sealed it and
// that something other than an authorized unseal opened -- the node itself
// reopens a platform-custody barrier at start -- is sealed again. An
// authorized unseal removes the record before it gives up the owner lock, so
// the check made under that lock finds none. It must not block the unseal,
// which may hold the registry's locks, so the check is made on its own.
func (s *TenantService) keepOwnerSeal(ctx context.Context, tenantID string) {
	if sealed, err := s.ownerSealed(ctx, tenantID); !sealed && err == nil {
		return
	}
	go s.sealOwnerSealed(context.WithoutCancel(ctx), tenantID)
}

// sealOwnerSealed seals tenantID's barrier when it is open under an
// owner-seal record, or under one that cannot be read.
func (s *TenantService) sealOwnerSealed(ctx context.Context, tenantID string) {
	defer s.ownerIntents.lock(tenantID)()
	if st, err := s.registry.TenantStatus(tenantID); err != nil || st.Sealed {
		return
	}
	sealed, err := s.ownerSealed(ctx, tenantID)
	if !sealed && err == nil {
		return
	}
	if err := s.registry.SealTenant(tenantID); err != nil {
		s.logger.Error("tenant barrier its owner sealed could not be sealed again",
			slog.String("tenant_id", tenantID), slog.Any("error", err))
		return
	}
	s.logger.Info("tenant barrier sealed again: only its owner's unseal opens it",
		slog.String("tenant_id", tenantID))
}

// unsealRequest is one unseal of a tenant barrier: an authorized one, by the
// owner with creds, or an unattended one.
type unsealRequest struct {
	creds seal.Credentials
	// keySent says the caller sent key material.
	keySent bool
	// keyless says the barrier's own record names the none strategy, which
	// has no key to send.
	keyless bool
	// unattended is an unseal nobody called for; seals is the tenant's owner
	// seal count when it began.
	unattended bool
	seals      uint64
	// unlock releases the owner lock once applyUnseal took it.
	unlock func()
}

// release gives up the owner lock, if req holds it.
func (r *unsealRequest) release() {
	if r.unlock != nil {
		r.unlock()
		r.unlock = nil
	}
}

// errStaysSealed ends an unattended unseal that may not open the barrier. It
// never leaves the package.
var errStaysSealed = errors.New("tenant: barrier is not to be unsealed unattended")

// checkUnsealKey checks what was sent with an unseal against what the barrier
// opens with, before any provider is asked. A barrier whose owner names a key
// reference takes no key, and one sent with it is refused; every other
// barrier needs the caller's key, unless it is recorded as having none, and is
// never opened unattended.
func (r *unsealRequest) checkUnsealKey(keyed bool) error {
	switch {
	case keyed && r.keySent:
		return &TenantFieldError{Field: "key", Reason: "this barrier is unsealed by its key provider and takes no key"}
	case !keyed && r.unattended:
		return errStaysSealed
	case !keyed && !r.keySent && !r.keyless:
		return ErrEmptyPassphrase
	}
	return nil
}

// applyUnseal is where an unseal is applied: it takes tenantID's owner lock,
// which req then holds until release, and for an unattended unseal reads the
// owner's intent again under it. The init lock is not held.
func (s *TenantService) applyUnseal(ctx context.Context, tenantID string, req *unsealRequest) error {
	req.unlock = s.ownerIntents.lock(tenantID)
	if !req.unattended {
		return nil
	}
	if s.ownerIntents.generation(tenantID) != req.seals || s.clusterSealRefuses(tenantID) {
		return errStaysSealed
	}
	sealed, err := s.ownerSealed(ctx, tenantID)
	if err == nil && sealed {
		err = errStaysSealed
	}
	return err
}
