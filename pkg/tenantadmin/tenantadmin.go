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

// Package tenantadmin records the first admin of a tenant whose identity
// records cannot be written yet.
//
// A tenant of a dedicated isolation type (barrier, volume, raft) keeps its
// users, roles and certificate bindings behind its own barrier
// (tenant.IAMBehindTenantBarrier), and that barrier does not exist until the
// tenant admin initializes it. Tenant onboarding nevertheless binds the
// admin's certificate when the tenant is created. For such a tenant the
// binding is recorded here, in the tenant's identity namespace on the
// replicated system store -- readable while the tenant barrier is sealed --
// and it does two things until the barrier is initialized:
//
//   - it is the ONLY certificate the barrier's trust-on-first-init window
//     admits (pkg/auth/middleware), so whoever initializes the barrier is the
//     admin the platform operator onboarded; and
//   - once the barrier is up, the admin's account is created from it, bound
//     to that certificate and granted the tenant's Admin role, and the record
//     is deleted (pkg/bootstrap.CompletePendingTenantAdmin).
package tenantadmin

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// pendingKey is the reserved key a tenant's pending admin lives under inside
// its identity namespace. A data-plane key cannot reach it: the data plane is
// "{tenant}/{database}/..." and a database name cannot hold ':'.
const pendingKey = "__sys:pending-admin"

// pendingSOKey is the reserved key a tenant's pending Security Officer lives
// under, beside pendingKey and in the same shape: tenant create's optional SO
// (bootstrap.TenantProvisionConfig.SO) waits there, as the first admin does,
// for the tenant barrier that holds the SO's account.
const pendingSOKey = "__sys:pending-so"

// Pending is a tenant admin onboarded before the tenant's identity records
// could be written.
type Pending struct {
	// Username is the admin account to create.
	Username string `json:"username"`

	// Thumbprint is the SPKI thumbprint (user.ComputeSPKIThumbprint) of the
	// certificate the admin was onboarded with.
	Thumbprint string `json:"thumbprint"`

	// NotAfter is that certificate's expiry; the binding carries it.
	NotAfter time.Time `json:"not_after"`

	// Serial is the certificate's serial when this cluster signed it (a CSR
	// onboarding), empty for a bring-your-own certificate.
	Serial string `json:"serial,omitempty"`

	// stored is the record's encoding as Get read it, which Delete compares
	// against; nil for a record built in memory.
	stored []byte
}

// Store reads and writes pending tenant admins.
type Store interface {
	// Create records tenantID's pending admin only if the tenant has none,
	// decided atomically against the replicated store; an existing record is
	// never replaced (*AlreadyPendingError), exactly as `qrdb init` never
	// replaces an established first admin. Two concurrent onboardings of the
	// same tenant cannot both record one.
	Create(ctx context.Context, tenantID string, p *Pending) error

	// Get returns tenantID's pending admin, or (nil, nil) when it has none.
	Get(ctx context.Context, tenantID string) (*Pending, error)

	// Delete removes tenantID's pending admin only while it is still read,
	// the record the caller read (Get) or recorded (Create), decided
	// atomically against the replicated store. It reports deleted=false,
	// with a nil error, when the tenant has no record or a different one:
	// whoever got there first finished the work, and a record recorded
	// since is never removed by a caller that never saw it.
	Delete(ctx context.Context, tenantID string, read *Pending) (deleted bool, err error)
}

// KVStore is the built-in Store over the replicated system store.
type KVStore struct {
	store kvstore.KVStore
	key   string
}

// Compile-time interface check.
var _ Store = (*KVStore)(nil)

// NewKVStore returns the built-in Store over store, which must be the
// replicated system store (not a tenant-confined one): it confines each
// tenant itself.
func NewKVStore(store kvstore.KVStore) *KVStore {
	return &KVStore{store: store, key: pendingKey}
}

// NewSOKVStore returns the Store of tenants' pending Security Officers over
// the same replicated store: one record per tenant under __sys:pending-so,
// with NewKVStore's semantics.
func NewSOKVStore(store kvstore.KVStore) *KVStore {
	return &KVStore{store: store, key: pendingSOKey}
}

func (s *KVStore) scoped(tenantID string) (kvstore.KVStore, error) {
	if err := tenant.ValidateTenantIDShape(tenantID); err != nil {
		return nil, &InvalidTenantError{TenantID: tenantID, Err: err}
	}
	if tenantid.IsSystem(tenantID) {
		// The system tenant's admin is created by first boot, never pending.
		return nil, &InvalidTenantError{TenantID: tenantID}
	}
	scoped, err := kvstore.NewNamespacedKVStore(s.store, tenant.IdentityNamespace(tenantID))
	if err != nil {
		return nil, &StoreError{Op: "scope", Err: err}
	}
	return scoped, nil
}

// Create implements Store. The store must offer kvstore.AtomicKVStore; one
// that does not is refused rather than written with a check-then-put that
// two writers could both pass.
func (s *KVStore) Create(ctx context.Context, tenantID string, p *Pending) error {
	if p == nil || p.Username == "" || p.Thumbprint == "" {
		return &IncompleteError{}
	}
	scoped, err := s.scoped(tenantID)
	if err != nil {
		return err
	}
	atomic, ok := scoped.(kvstore.AtomicKVStore)
	if !ok {
		return &StoreError{Op: "create", Err: kvstore.ErrAtomicWriteUnsupported}
	}
	value, err := json.Marshal(p)
	if err != nil {
		return &StoreError{Op: "encode", Err: err}
	}
	stored, err := atomic.PutIfAbsent(ctx, s.key, value)
	if err != nil {
		return &StoreError{Op: "create", Err: err}
	}
	if !stored {
		return &AlreadyPendingError{TenantID: tenantID}
	}
	return nil
}

// Get implements Store.
func (s *KVStore) Get(ctx context.Context, tenantID string) (*Pending, error) {
	scoped, err := s.scoped(tenantID)
	if err != nil {
		return nil, err
	}
	value, err := scoped.Get(ctx, s.key)
	if err != nil {
		return nil, &StoreError{Op: "get", Err: err}
	}
	if value == nil {
		return nil, nil
	}
	var p Pending
	if err := json.Unmarshal(value, &p); err != nil {
		return nil, &StoreError{Op: "decode", Err: err}
	}
	p.stored = value
	return &p, nil
}

// Delete implements Store.
func (s *KVStore) Delete(ctx context.Context, tenantID string, read *Pending) (bool, error) {
	if read == nil {
		return false, &IncompleteError{}
	}
	scoped, err := s.scoped(tenantID)
	if err != nil {
		return false, err
	}
	atomic, ok := scoped.(kvstore.AtomicKVStore)
	if !ok {
		return false, &StoreError{Op: "delete", Err: kvstore.ErrAtomicWriteUnsupported}
	}
	expected := read.stored
	if expected == nil {
		// A record built in memory is compared as Create encoded it.
		if expected, err = json.Marshal(read); err != nil {
			return false, &StoreError{Op: "encode", Err: err}
		}
	}
	deleted, err := atomic.CompareAndDelete(ctx, s.key, expected)
	if err != nil {
		return false, &StoreError{Op: "delete", Err: err}
	}
	return deleted, nil
}
