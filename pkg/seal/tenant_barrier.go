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
	"log/slog"
	"strings"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TenantBarrier wraps a *StorageBarrier with tenant-specific isolation.
// Each tenant gets its own DEK, root key path, and storage namespace.
// The underlying storage backend is prefixed with "{tenantID}/" so all
// keys are isolated per tenant.
type TenantBarrier struct {
	tenantID string
	barrier  *StorageBarrier
	// incarnation names the registration of the tenant this barrier
	// serves: a migration's replacement barrier (ReplaceTenantBarrier)
	// carries its predecessor's, a tenant registered again under the same
	// ID after it was removed gets a new one. See sameIncarnation.
	incarnation *tenantIncarnation
}

// tenantIncarnation is the identity of one registration of a tenant. It is
// not zero-sized, so every allocation is a distinct pointer.
type tenantIncarnation struct{ _ byte }

// sameIncarnation reports whether t and other serve one incarnation of one
// tenant: they are the same barrier, or one replaced the other through
// BarrierRegistry.ReplaceTenantBarrier (an encryption migration) or a
// volume-pool move's reattach. A tenant removed and registered again under
// the same ID is a new incarnation, so a handle bound to the first never
// reaches the second. It is not exported: the module reaches it through
// internal/homecoord only, so it is no part of the public API.
func sameIncarnation(t, other *TenantBarrier) bool {
	return t != nil && other != nil && t.tenantID == other.tenantID && t.incarnation == other.incarnation
}

// init lends onSealingUnlessBegun, sameIncarnation and the registry's
// homeServices to the module's internal/homecoord through internal/sealhook,
// and the two halves of the epoch bookkeeping a caller outside this package
// needs to the callers that package names.
func init() {
	sealhook.OnSealingUnlessBegun = func(b any, fn func(context.Context) error) bool {
		sb, _ := b.(*StorageBarrier)
		return sb != nil && onSealingUnlessBegun(sb, fn)
	}
	sealhook.SameIncarnation = func(t, other any) bool {
		a, _ := t.(*TenantBarrier)
		o, _ := other.(*TenantBarrier)
		return sameIncarnation(a, o)
	}
	sealhook.EncryptUntilStored = func(b any, plaintext []byte) ([]byte, func(), bool, error) {
		sb, _ := b.(*StorageBarrier)
		if sb == nil {
			return nil, nil, false, nil
		}
		ciphertext, stored, err := sb.encryptUntilStored(plaintext)
		return ciphertext, stored, true, err
	}
	sealhook.BeginRead = func(b any) func() {
		sb, _ := b.(*StorageBarrier)
		if tb, _ := b.(*TenantBarrier); tb != nil {
			sb = tb.barrier
		}
		if sb == nil {
			return func() {}
		}
		turn := sb.retirement.reads.begin()
		return func() { sb.retirement.reads.end(turn) }
	}
	sealhook.SetHomeServices = func(registry, source any) {
		if r, _ := registry.(*BarrierRegistry); r != nil {
			r.homeServices.Store(&source)
		}
	}
	sealhook.HomeServices = func(registry any) any {
		r, _ := registry.(*BarrierRegistry)
		if r == nil {
			return nil
		}
		if source := r.homeServices.Load(); source != nil {
			return *source
		}
		return nil
	}
}

// NewTenantBarrier creates a new tenant-specific barrier with namespace isolation.
// The base storage backend is wrapped with a prefix of "{tenantID}/" so all
// keys are isolated per tenant.
func NewTenantBarrier(
	tenantID string,
	logger *slog.Logger,
	base StorageBackend,
	config BarrierConfig,
	strategies ...SealingStrategy,
) (*TenantBarrier, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if base == nil {
		return nil, ErrNilStorageBackend
	}

	// Namespace-isolate storage for this tenant.
	nsBackend := NewNamespacedBackend(tenantID+"/", base)

	// Override root key path for tenant isolation.
	if config.RootKeyPath == "" {
		config.RootKeyPath = "tenant/" + tenantID + "/root-key"
	}

	barrier, err := NewStorageBarrier(logger.With(slog.String("tenant", tenantID)), nsBackend, config, strategies...)
	if err != nil {
		return nil, err
	}

	return &TenantBarrier{
		tenantID:    tenantID,
		barrier:     barrier,
		incarnation: new(tenantIncarnation),
	}, nil
}

// WrapTenantBarrier wraps an existing *StorageBarrier as a TenantBarrier for
// the given tenant. It is used by the per-tenant encryption-migration commit:
// after the tenant's data is re-encrypted and the keyed barrier is reopened
// (StorageBarrier.ReopenKeyed), the result is wrapped and swapped into the
// registry via ReplaceTenantBarrier.
func WrapTenantBarrier(tenantID string, barrier *StorageBarrier) *TenantBarrier {
	return &TenantBarrier{tenantID: tenantID, barrier: barrier, incarnation: new(tenantIncarnation)}
}

// TenantID returns the identifier of this tenant barrier.
func (t *TenantBarrier) TenantID() string { return t.tenantID }

// Barrier returns the underlying StorageBarrier instance for advanced
// operations such as Shamir quorum management or master key export.
func (t *TenantBarrier) Barrier() *StorageBarrier { return t.barrier }

// IsSealed reports whether the tenant barrier is in sealed state.
func (t *TenantBarrier) IsSealed() bool { return t.barrier.IsSealed() }

// Status returns the current tenant barrier status.
func (t *TenantBarrier) Status() *BarrierStatus { return t.barrier.Status() }

// Initialize generates a new root key for this tenant, seals it with the best
// available strategy, and transitions the tenant barrier to the unsealed state.
func (t *TenantBarrier) Initialize(ctx context.Context, creds Credentials) error {
	return t.barrier.Initialize(ctx, creds)
}

// Unseal loads the tenant's sealed root key blob, unseals it with the matching
// strategy, and transitions the tenant barrier to the unsealed state.
func (t *TenantBarrier) Unseal(ctx context.Context, creds Credentials) error {
	return t.barrier.Unseal(ctx, creds)
}

// UnsealWithStrategy unseals the tenant barrier with exactly strategy; see
// StorageBarrier.UnsealWithStrategy.
func (t *TenantBarrier) UnsealWithStrategy(ctx context.Context, strategy SealingStrategy, creds Credentials) error {
	return t.barrier.UnsealWithStrategy(ctx, strategy, creds)
}

// InitializeShamir initializes this tenant barrier under Shamir custody and
// seals the unseal key's M-of-N shares to the tenant's enrolled share holders
// via the CeremonyDistributor. No share bytes are returned. The tenant
// barrier must have been registered with a ShamirStrategy and a populated
// ShamirConfig (see BarrierRegistry.RegisterTenantPooledShamir). Quorum
// rounds are owned by the tenant's own StorageBarrier, so they are isolated
// per tenant.
func (t *TenantBarrier) InitializeShamir(ctx context.Context, policy FactorPolicy) (*ShamirInitParams, error) {
	return t.barrier.InitializeShamir(ctx, policy)
}

// Seal transitions the tenant barrier to sealed state and releases the
// encryptor. All subsequent storage operations will return ErrSealed until
// Unseal is called again.
func (t *TenantBarrier) Seal() error {
	return t.barrier.Seal()
}

// Get retrieves and decrypts the value for the given key from the tenant's
// encrypted storage.
func (t *TenantBarrier) Get(ctx context.Context, key string) ([]byte, error) {
	return t.barrier.Get(ctx, key)
}

// Put encrypts the value and stores it under the given key in the tenant's
// encrypted storage.
func (t *TenantBarrier) Put(ctx context.Context, key string, value []byte) error {
	return t.barrier.Put(ctx, key, value)
}

// PutIfAbsent encrypts the value and atomically stores it under the given key
// in the tenant's encrypted storage only if the key does not already exist.
func (t *TenantBarrier) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return t.barrier.PutIfAbsent(ctx, key, value)
}

// CompareAndDelete removes key only when its stored value still equals
// expected, delegating to the underlying barrier.
func (t *TenantBarrier) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return t.barrier.CompareAndDelete(ctx, key, expected)
}

// CompareAndSwap replaces the key's value in the tenant's storage only when it
// still equals expected.
func (t *TenantBarrier) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return t.barrier.CompareAndSwap(ctx, key, expected, next)
}

// HasGuardedBatch reports whether the tenant's barrier can apply a guarded
// batch over its backend.
func (t *TenantBarrier) HasGuardedBatch() bool {
	return t.barrier.HasGuardedBatch()
}

// PutAllIfAllUnchanged encrypts the writes with the tenant's DEK and applies
// them atomically, only while every guard holds its expected plaintext. See
// StorageBarrier.PutAllIfAllUnchanged.
func (t *TenantBarrier) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return t.barrier.PutAllIfAllUnchanged(ctx, guards, writes)
}

// Delete removes the key from the tenant's storage.
func (t *TenantBarrier) Delete(ctx context.Context, key string) error {
	return t.barrier.Delete(ctx, key)
}

// List returns all keys matching the given prefix from the tenant's storage.
func (t *TenantBarrier) List(ctx context.Context, prefix string) ([]string, error) {
	return t.barrier.List(ctx, prefix)
}

// Scan iterates over all key-value pairs matching the given prefix from the
// tenant's storage, with each value decrypted, invoking fn for each entry.
func (t *TenantBarrier) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	return t.barrier.Scan(ctx, prefix, fn)
}

// Exists checks if a key exists in the tenant's storage.
func (t *TenantBarrier) Exists(ctx context.Context, key string) (bool, error) {
	return t.barrier.Exists(ctx, key)
}

// Close seals the tenant barrier and closes the underlying storage backend.
func (t *TenantBarrier) Close() error {
	return t.barrier.Close()
}

// NamespacedBackend wraps a StorageBackend and prefixes all keys with a namespace.
// This provides storage isolation between tenants sharing the same underlying
// storage backend.
type NamespacedBackend struct {
	prefix string
	base   StorageBackend
}

// Compile-time interface check.
var (
	_ StorageBackend      = (*NamespacedBackend)(nil)
	_ guardedBatchBackend = (*NamespacedBackend)(nil)
)

// NewNamespacedBackend creates a new NamespacedBackend that prefixes all keys
// with the given prefix.
func NewNamespacedBackend(prefix string, base StorageBackend) *NamespacedBackend {
	return &NamespacedBackend{prefix: prefix, base: base}
}

// Get retrieves the value for the namespaced key.
func (n *NamespacedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return n.base.Get(ctx, n.prefix+key)
}

// Put stores the value under the namespaced key.
func (n *NamespacedBackend) Put(ctx context.Context, key string, data []byte) error {
	return n.base.Put(ctx, n.prefix+key, data)
}

// PutIfAbsent atomically stores the value under the namespaced key only if the
// key does not already exist. Atomicity is delegated to the base backend.
func (n *NamespacedBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	return n.base.PutIfAbsent(ctx, n.prefix+key, data)
}

// CompareAndDelete removes the namespaced key only when its stored value
// still equals expected.
func (n *NamespacedBackend) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	// n.base is typed StorageBackend, which guardedDeleteBackend's doc comment
	// (and storageBackendImpliesGuardedDelete in barrier_guarded_writes_test.go)
	// establishes it always satisfies, so !ok is unreachable here. Kept for
	// symmetry with the genuinely-fallible CompareAndSwap probe below
	// (go-qrdb#552).
	guarded, ok := n.base.(guardedDeleteBackend)
	if !ok {
		return false, ErrGuardedDeleteUnsupported
	}
	return guarded.CompareAndDelete(ctx, n.prefix+key, expected)
}

// CompareAndSwap replaces the namespaced key's value only when it still equals
// expected. A base offering no guarded swap is refused rather than degraded.
func (n *NamespacedBackend) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	guarded, ok := n.base.(guardedSwapBackend)
	if !ok {
		return false, ErrGuardedSwapUnsupported
	}
	return guarded.CompareAndSwap(ctx, n.prefix+key, expected, next)
}

// HasGuardedBatch reports whether the backend under the namespace can apply
// a guarded batch.
func (n *NamespacedBackend) HasGuardedBatch() bool {
	return HasGuardedBatch(n.base)
}

// PutAllIfAllUnchanged applies the writes under their namespaced keys, only
// while every namespaced guard holds. Atomicity is the base backend's; a base
// offering no guarded batch is refused rather than degraded.
func (n *NamespacedBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	batcher, ok := n.base.(guardedBatchBackend)
	if !ok {
		return false, &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}
	prefixedGuards := make([]kvstore.Guard, len(guards))
	for i, g := range guards {
		prefixedGuards[i] = kvstore.Guard{Key: n.prefix + g.Key, Value: g.Value}
	}
	prefixedWrites := make([]kvstore.KV, len(writes))
	for i, w := range writes {
		prefixedWrites[i] = kvstore.KV{Key: n.prefix + w.Key, Value: w.Value, Delete: w.Delete}
	}
	return batcher.PutAllIfAllUnchanged(ctx, prefixedGuards, prefixedWrites)
}

// Delete removes the namespaced key from storage.
func (n *NamespacedBackend) Delete(ctx context.Context, key string) error {
	return n.base.Delete(ctx, n.prefix+key)
}

// List returns all keys matching the given prefix, with the namespace prefix
// stripped from returned keys.
func (n *NamespacedBackend) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := n.base.List(ctx, n.prefix+prefix)
	if err != nil {
		return nil, err
	}
	// Strip namespace prefix from returned keys.
	stripped := make([]string, len(keys))
	for i, k := range keys {
		stripped[i] = strings.TrimPrefix(k, n.prefix)
	}
	return stripped, nil
}

// Scan iterates over all key-value pairs matching the given prefix, with the
// namespace prefix stripped from returned keys, invoking fn for each entry.
func (n *NamespacedBackend) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	return n.base.Scan(ctx, n.prefix+prefix, func(key string, value []byte) error {
		return fn(strings.TrimPrefix(key, n.prefix), value)
	})
}

// Exists reports whether the namespaced key exists in storage.
func (n *NamespacedBackend) Exists(ctx context.Context, key string) (bool, error) {
	return n.base.Exists(ctx, n.prefix+key)
}

// Close is a no-op. Closing the base backend is the caller's responsibility.
func (n *NamespacedBackend) Close() error {
	return nil
}
