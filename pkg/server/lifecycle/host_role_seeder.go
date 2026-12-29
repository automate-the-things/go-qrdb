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

package lifecycle

import (
	"bytes"
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// HostRoleSeederPrincipal is the fixed principal every reconcile made
// through a BuiltInRoleSeeder is audited under.
const HostRoleSeederPrincipal = "host:builtin-role-seeder"

// HostRoleSeederError is the typed refusal of a BuiltInRoleSeeder call:
// the seeder was obtained before the node finished composition (module
// registration and the tenant service included), the tenant id is empty
// or invalid, or the tenant does not exist (never provisioned, or
// deleted).
type HostRoleSeederError struct {
	TenantID string
	Reason   string
}

func (e *HostRoleSeederError) Error() string {
	return "host built-in role seeder: tenant " + e.TenantID + ": " + e.Reason
}

// tenantLookup is the tenant-existence check a BuiltInRoleSeeder makes
// before it writes; *tenant.TenantService satisfies it. GetTenantRecord
// returns the stored record bytes (the shared-store value under
// tenant.MetadataKey) with the info decoded from them and judged by its
// local-resolution check, and an error matching tenant.ErrTenantNotFound
// for a tenant with no stored record.
type tenantLookup interface {
	GetTenantRecord(ctx context.Context, tenantID string) ([]byte, *tenant.TenantInfo, error)
}

// errTenantGone is the seeder's answer for a tenant that does not exist,
// whether it never did, was deleted before the call, or was deleted while
// the call's writes were in flight (the tombstone fence refused them).
func errTenantGone(tenantID string) *HostRoleSeederError {
	return &HostRoleSeederError{TenantID: tenantID, Reason: "tenant does not exist"}
}

// notApplied marks a refusal the seeder's fence diagnosed as definite: the
// batch wrote nothing, so the role store returns it at once rather than
// reconciling an outcome it believes unknown.
func notApplied(err *HostRoleSeederError) error {
	return &kvstore.NotAppliedError{Err: err}
}

// livenessReadStore is the store the seeders' identity index reads the
// tenant's tombstone through: the shared store, with a failed read marked
// not applied. The index reads the tombstone before it proposes the claim's
// batch, so a read that fails leaves nothing written, and the role store
// returns it at once instead of polling for an unknown outcome.
type livenessReadStore struct {
	kvstore.KVStore
}

// Get reads key from the shared store; a failed read is marked not applied.
func (s livenessReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := s.KVStore.Get(ctx, key)
	if err != nil {
		return nil, &kvstore.NotAppliedError{Err: err}
	}
	return value, nil
}

// tenantFencedKVStore is the shared store a BuiltInRoleSeeder writes
// through, with every write made conditional, in the same guarded batch, on
// the tenant's deletion tombstone still being absent. Tenant deletion writes the tombstone before it removes the
// metadata record and reclaims the keyspace, so a role write that commits
// after the delete is refused, and one that committed before it is
// reclaimed by the teardown: no role outlives the tenant. The tombstone and
// the identity namespace are keys of the same replicated system store, so
// the guard and the write commit together.
//
// Reads pass through unchanged. A guarded write the fence or the record
// guard refuses answers errTenantGone (or the record-changed refusal)
// marked kvstore.ErrNotApplied, rather than a bare "not applied": the role
// store never mistakes a deleted tenant for a lost race on one of its own
// guards, and returns the definite refusal at once instead of polling for
// an ambiguous outcome.
type tenantFencedKVStore struct {
	kvstore.KVStore
	multi    kvstore.MultiGuardedBatchKVStore
	tenantID string
	fence    kvstore.Guard
	// record guards the tenant's metadata record on the exact bytes the
	// call's lookup decoded and checked (guardRecord): a create undone,
	// which removes the record and writes no tombstone, or a record
	// replaced, even by one reusing the id, refuses every later write.
	record kvstore.Guard
}

var (
	_ kvstore.AtomicKVStore            = (*tenantFencedKVStore)(nil)
	_ kvstore.MultiGuardedBatchKVStore = (*tenantFencedKVStore)(nil)
	_ kvstore.GuardedBatchReporter     = (*tenantFencedKVStore)(nil)
)

// newTenantFencedKVStore reads tenantID's tombstone from shared and returns
// the store that fences every write on its absence. A tombstone already
// present answers errTenantGone and nothing is written: tenant deletion
// writes it before it removes the metadata record, so a call that starts
// between the two must not take the retirement tombstone for a live
// tenant, and a recreated tenant has released its id's undone tombstone,
// so a live tenant never has one. A shared store without a guarded batch
// cannot fence and is refused.
func newTenantFencedKVStore(ctx context.Context, shared kvstore.KVStore, tenantID string) (*tenantFencedKVStore, error) {
	multi, ok := shared.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "shared store has no guarded batch to fence role writes on the tenant's deletion"}
	}
	key := tenant.TombstonePrefix + tenantID
	current, err := shared.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if current != nil {
		return nil, errTenantGone(tenantID)
	}
	return &tenantFencedKVStore{
		KVStore:  shared,
		multi:    multi,
		tenantID: tenantID,
		fence:    kvstore.Guard{Key: key},
	}, nil
}

// guardRecord guards every later write on the tenant's metadata record
// holding record, the bytes the call's lookup decoded and checked. It reads
// nothing: a record re-read here could be a replacement committed after the
// lookup (a create undone and its id reused), one the lookup never judged.
// An empty record (no record to guard on) answers errTenantGone.
func (f *tenantFencedKVStore) guardRecord(record []byte) error {
	if len(record) == 0 {
		return errTenantGone(f.tenantID)
	}
	f.record = kvstore.Guard{Key: tenant.MetadataKey(f.tenantID), Value: record}
	return nil
}

// apply commits writes under guards plus the tombstone fence and the record
// guard. A batch refused while the tombstone is present or the record is
// gone answers errTenantGone, and one refused on a changed record answers
// that refusal; one refused on the caller's own guards answers
// applied=false, as the inner store would. A refused batch wrote nothing, so
// a failure of the diagnostic reads that follow it is marked not applied
// (keeping its cause): the role store returns it at once rather than poll
// for an outcome it would otherwise believe unknown.
func (f *tenantFencedKVStore) apply(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	all := make([]kvstore.Guard, 0, len(guards)+2)
	all = append(all, guards...)
	all = append(all, f.fence, f.record)
	applied, err := f.multi.PutAllIfAllUnchanged(ctx, all, writes)
	if err != nil || applied {
		return applied, err
	}
	tombstone, err := f.KVStore.Get(ctx, f.fence.Key)
	if err != nil {
		return false, &kvstore.NotAppliedError{Err: err}
	}
	if tombstone != nil {
		return false, notApplied(errTenantGone(f.tenantID))
	}
	record, err := f.KVStore.Get(ctx, f.record.Key)
	if err != nil {
		return false, &kvstore.NotAppliedError{Err: err}
	}
	if record == nil {
		return false, notApplied(errTenantGone(f.tenantID))
	}
	if !bytes.Equal(record, f.record.Value) {
		return false, notApplied(&HostRoleSeederError{TenantID: f.tenantID, Reason: "tenant record changed while its roles converged"})
	}
	return false, nil
}

// applyUnconditional commits writes that carry no guard of their own.
func (f *tenantFencedKVStore) applyUnconditional(ctx context.Context, writes []kvstore.KV) error {
	applied, err := f.apply(ctx, nil, writes)
	if err == nil && !applied {
		// Only the fence guards the batch, yet apply found it holding: the
		// store refused a write it should have made.
		return errors.New("host built-in role seeder: tenant " + f.tenantID + ": fenced write not applied")
	}
	return err
}

// Put implements kvstore.KVStore, fenced.
func (f *tenantFencedKVStore) Put(ctx context.Context, key string, value []byte) error {
	return f.applyUnconditional(ctx, []kvstore.KV{{Key: key, Value: value}})
}

// Delete implements kvstore.KVStore, fenced.
func (f *tenantFencedKVStore) Delete(ctx context.Context, key string) error {
	return f.applyUnconditional(ctx, []kvstore.KV{{Key: key, Delete: true}})
}

// PutIfAbsent implements kvstore.AtomicKVStore, fenced.
func (f *tenantFencedKVStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return f.apply(ctx, []kvstore.Guard{{Key: key}}, []kvstore.KV{{Key: key, Value: value}})
}

// CompareAndDelete implements kvstore.AtomicKVStore, fenced. A nil expected
// value matches only a present, empty value, never an absent key.
func (f *tenantFencedKVStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return f.apply(ctx, []kvstore.Guard{{Key: key, Value: presentValue(expected)}}, []kvstore.KV{{Key: key, Delete: true}})
}

// CompareAndSwap implements kvstore.AtomicKVStore, fenced. An absent key is
// never created.
func (f *tenantFencedKVStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return f.apply(ctx, []kvstore.Guard{{Key: key, Value: presentValue(expected)}}, []kvstore.KV{{Key: key, Value: next}})
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore, fenced.
func (f *tenantFencedKVStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return f.apply(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore, fenced.
func (f *tenantFencedKVStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return f.apply(ctx, guards, writes)
}

// HasGuardedBatch reports what the shared store reports.
func (f *tenantFencedKVStore) HasGuardedBatch() bool {
	return kvstore.HasGuardedBatch(f.multi)
}

// presentValue is v as a guard value that requires the key to be present.
func presentValue(v []byte) []byte {
	if v == nil {
		return []byte{}
	}
	return v
}

// BuiltInRoleSeeder creates or reconciles a tenant's built-in role set
// (role.BuiltInRoles) on behalf of the in-process host that composed this
// node (owner ruling 1957). The capability is handed out only at
// composition time, through Node.BuiltInRoleSeeder: it is reachable from
// no network transport, and the caller chooses only WHICH tenant to
// converge, never what to converge it to, so it asks no permission of the
// caller. Remote ReconcileBuiltInRoles keeps its roles:create and
// SO-exclusive checks unchanged.
//
// A prefix tenant's roles are written through the same namespaced,
// identity-indexed store the first-boot seeder (roleSeederAdapter) uses, so
// atomicity matches tenant provisioning. An isolated tenant's (barrier,
// volume, raft) are written to its home store through the node's store
// resolver, as the routed role service writes them: they take no claim in
// the system namespace, which would expose the tenant's role ids and
// association outside its home (Codex round 4 on #2075). Each call that
// changes a role is audited under HostRoleSeederPrincipal.
type BuiltInRoleSeeder struct {
	shared  kvstore.KVStore
	audit   audit.AuditLogger
	tenants tenantLookup
	// resolver reaches an isolated tenant's home store. It is nil on a node
	// with no barrier registry, which serves no isolated tenant; one that
	// reaches the seeder then is refused, never written to the shared store.
	resolver tenant.StoreResolver
}

// ReconcileBuiltInRoles seeds every built-in role absent from tenantID and
// re-permissions every stored built-in that drifted from the build's
// definition; custom roles are never read or written. A second call writes
// nothing. An empty tenantID is refused (the system tenant is named
// explicitly), as is an invalid one, a tenant that does not exist (never
// provisioned, or deleted: nothing is written under its namespace), and a
// call on a seeder from a node not yet composed. The reserved system
// tenant id is refused as invalid; the system tenant's built-ins are
// seeded at first boot, not through this seeder.
func (s *BuiltInRoleSeeder) ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*role.ReconcileReport, error) {
	if s == nil || s.shared == nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "node not composed: call after the node is built and its modules registered"}
	}
	if tenantID == "" {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "no tenant named"}
	}
	if err := tenant.ValidateTenantID(tenantID); err != nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "invalid tenant id: " + err.Error()}
	}
	// ValidateTenantID refuses the reserved system id, so every tenant that
	// reaches here has (or lacks) a stored record. Fail closed: without a
	// tenant service to ask, no tenant is known to exist.
	if s.tenants == nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "node not composed: tenant service not bound"}
	}
	// The tombstone is read BEFORE the lookup: one already present refuses
	// the call, and a delete that lands after this read writes the
	// tombstone every write below requires absent, so each is refused.
	fenced, err := newTenantFencedKVStore(ctx, s.shared, tenantID)
	if err != nil {
		return nil, err
	}
	record, info, err := s.tenants.GetTenantRecord(ctx, tenantID)
	if err != nil {
		if errors.Is(err, tenant.ErrTenantNotFound) {
			return nil, errTenantGone(tenantID)
		}
		return nil, err
	}
	// A tenant this node refuses to serve (its pool or catalog Assignment
	// does not resolve here) has nothing opened for it: no role is seeded.
	if info != nil && info.Refusal != nil {
		return nil, info.Refusal
	}
	// Every write is guarded on the record bytes the lookup decoded and
	// checked: an undone create removes the record without a tombstone, so
	// the tombstone fence alone would not refuse writes that follow the
	// rollback, and a record replaced after the lookup (the id reused) was
	// never judged servable here.
	if err := fenced.guardRecord(record); err != nil {
		return nil, err
	}
	var report *role.ReconcileReport
	if info != nil && info.EffectiveIsolationType() != tenant.IsolationPrefix {
		report, err = s.reconcileHome(ctx, tenantID, record)
	} else {
		report, err = s.reconcile(ctx, fenced, tenantID)
	}
	// The fence's refusal arrives marked not applied and wrapped by the
	// role store; the caller gets the bare *HostRoleSeederError.
	var gone *HostRoleSeederError
	if errors.As(err, &gone) {
		// The tenant was deleted (or its create undone, or its record
		// replaced) while its roles were converging: the tombstone fence
		// and the record guard refused every write after it, and the
		// teardown reclaims any made before it. The tenant is skipped.
		return nil, gone
	}
	// The identity index read the tombstone before its claim's batch and
	// refused: nothing was written, and the tenant is gone.
	var deleted *tenant.TenantDeletedError
	if errors.As(err, &deleted) {
		return nil, errTenantGone(tenantID)
	}
	return report, err
}

// reconcile converges tenantID's built-ins through fenced, the shared store
// with every write guarded on the tenant's tombstone.
//
// The role records live in the tenant's namespace and the identity claims and
// per-tenant entries in the system tenant's, through the same
// identityRoutedStore the CreateTenant seeder uses (Codex round 3 on #2075):
// an index over the tenant's namespace would put the claims where neither
// the resolved index nor DeleteTenant's RemoveTenantClaims reads them, so a
// tenant the host seeded first would keep claims its deletion never frees.
func (s *BuiltInRoleSeeder) reconcile(ctx context.Context, fenced kvstore.KVStore, tenantID string) (*role.ReconcileReport, error) {
	ns, err := newIdentityRoutedStore(fenced, tenantID)
	if err != nil {
		return nil, err
	}
	// The tombstones live in the shared store, as the fence reads them: the
	// index refuses the tenant's claim once it is tombstoned.
	live, err := tenant.NewKVTenantService(livenessReadStore{KVStore: s.shared}, nil)
	if err != nil {
		return nil, err
	}
	idx, err := tenant.NewIdentityIndex(ns, live)
	if err != nil {
		return nil, err
	}
	opts := []role.Option{role.WithIdentityIndex(idx), role.WithAtomicIdentity()}
	if s.audit != nil {
		opts = append(opts, role.WithAuditLogger(s.audit))
	}
	store, err := role.NewStore(ns, opts...)
	if err != nil {
		return nil, err
	}
	// The audit actor is the fixed host principal, set here inside go-qrdb:
	// the host supplies no identity, and holds no permission through it.
	hostCtx := auth.WithIdentity(tenant.WithTenantID(ctx, tenantID), &auth.Identity{Subject: HostRoleSeederPrincipal, TenantID: tenantID})
	return store.ReconcileBuiltInRoles(hostCtx, tenantID)
}

// reconcileHome converges an isolated tenant's built-in roles in its home
// store. The identity index is the resolved one the routed role service
// uses: it places the tenant in its home and writes no claim to the system
// namespace.
//
// record is the tenant record the caller checked. The home store is not
// guarded on it as the shared-store writes are, so the record is read again
// once the home has resolved and must still be those bytes, servable here,
// with no tombstone beside it: a record replaced while Resolve ran (the id
// reused after an undone create) may name a different home, one this call
// never judged (Codex round 5 on #2075).
func (s *BuiltInRoleSeeder) reconcileHome(ctx context.Context, tenantID string, record []byte) (*role.ReconcileReport, error) {
	if s.resolver == nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "isolated tenant: no home store is reachable on this node"}
	}
	home, err := s.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	again, info, err := s.tenants.GetTenantRecord(ctx, tenantID)
	if errors.Is(err, tenant.ErrTenantNotFound) {
		return nil, errTenantGone(tenantID)
	}
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(again, record) {
		return nil, errTenantGone(tenantID)
	}
	if info != nil && info.Refusal != nil {
		return nil, info.Refusal
	}
	tombstone, err := s.shared.Get(ctx, tenant.TombstonePrefix+tenantID)
	if err != nil {
		return nil, err
	}
	if tombstone != nil {
		return nil, errTenantGone(tenantID)
	}
	idx, err := tenant.NewResolvedIdentityIndex(s.resolver)
	if err != nil {
		return nil, err
	}
	opts := []role.Option{role.WithIdentityIndex(idx)}
	if s.audit != nil {
		opts = append(opts, role.WithAuditLogger(s.audit))
	}
	store, err := role.NewStore(home, opts...)
	if err != nil {
		return nil, err
	}
	hostCtx := auth.WithIdentity(tenant.WithTenantID(ctx, tenantID), &auth.Identity{Subject: HostRoleSeederPrincipal, TenantID: tenantID})
	return store.ReconcileBuiltInRoles(hostCtx, tenantID)
}

// BuiltInRoleSeeder returns the seeder an in-process host uses to create or
// reconcile a tenant's built-in roles without holding role permissions
// (owner ruling 1957). It is never nil: on a node not yet composed, the
// seeder refuses every call with *HostRoleSeederError.
func (n *Node) BuiltInRoleSeeder() *BuiltInRoleSeeder {
	if n == nil || n.hostRoleSeeder == nil {
		return &BuiltInRoleSeeder{}
	}
	return n.hostRoleSeeder
}
