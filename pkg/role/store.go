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

package role

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// keyPrefixPrimary is the prefix for role primary records keyed by ID.
	keyPrefixPrimary = tenant.RoleRecordPrefix

	// keyPrefixTenant is the prefix for the tenant-to-role index.
	keyPrefixTenant = "__sys:roles/tenant/"

	// keyPrefixName is the prefix for the role name secondary index.
	keyPrefixName = "__sys:role_idx/name/"

	// defaultPageSize is used when ListRolesRequest.PageSize is zero.
	defaultPageSize = 100
)

// Compile-time interface check.
var _ RoleServicer = (*kvRoleStore)(nil)

// kvRoleStore implements RoleServicer backed by a KVStore with secondary
// indexes for tenant listing and name uniqueness.
//
// Key schema:
//
//	__sys:roles/id/{roleID}                      -> Role JSON (primary)
//	__sys:roles/tenant/{tenantID}/{roleID}       -> roleID (as bytes)
//	__sys:role_idx/name/{tenantID}/{roleName}    -> roleID (as bytes)
//
// A name index entry holds only the role's id, and an id can be used again,
// so the entry does not show whose it is. The role record decides, by one
// rule:
//
//   - An entry is written only while its name has none, and only for a record
//     that carries the name: the one the same request is about to write, or
//     the one a repair has read.
//   - An entry is removed only by the request whose write of the record gave
//     the name up, which is a rename or the mark of a delete, and by the
//     request that wrote the entry and whose record is not there to carry it.
//
// A rename and the mark of a delete replace exactly the record they read, so
// one request alone gives a name up. With a guarded batch the entry changes
// in one step with the record, or while the record is as it was read. With
// single keys the entry is claimed before the record is written and removed
// after it, and a rename reads the record once more before it removes an entry.
// That read and the removal are two steps. An entry that one request cannot prove
// to be its own stays and is reported; GetRoleByName finds nothing under it.
//
// One index does NOT live here: the system-plane identity index that maps a
// role id to the tenant holding it. That entry is cross-tenant by nature and
// belongs in the system tenant's identity namespace, so it is written
// through an injected tenant.IdentityIndex (see WithIdentityIndex) rather
// than into this store — a tenant's own store must not be able to write
// outside its tenant.
type kvRoleStore struct {
	store          kvstore.KVStore
	quotaChecker   quota.Checker        // optional; nil skips quota enforcement
	quota          quotaReserver        // set by WithQuota; nil meters no role
	audit          audit.AuditLogger    // optional; nil disables audit emission
	identity       tenant.IdentityIndex // optional; nil skips identity-index maintenance
	atomicIdentity bool                 // set by WithAtomicIdentity; see that option's doc
	holders        HolderRevoker        // set by WithHolderRevoker; nil refuses DeleteRole

	// reconcilePollInterval/reconcileWindow bound reconcileAmbiguousCreate's
	// retry loop. Zero means "use the production default"; see that
	// function's doc and WithReconcilePolling for why a test overrides them.
	reconcilePollInterval time.Duration
	reconcileWindow       time.Duration
}

// NewStore creates a new KVStore-backed RoleServicer. The provided
// kvstore must not be nil. Optional Options (e.g. WithAuditLogger) tune
// the store's behavior.
//
// Refuses construction — rather than silently degrading — when
// WithAtomicIdentity is set without WithIdentityIndex (there would be no
// claim to make atomic) or over a store that does not implement
// kvstore.MultiGuardedBatchKVStore (there would be nothing to make it atomic
// WITH). Both are caller configuration errors, not runtime conditions: a
// store's capabilities and a package's options are fixed at construction, so
// there is nothing to gain by deferring the failure to the first CreateRole
// call — and something to lose, since that failure would then depend on
// which caller happens to create the first role.
//
// MultiGuardedBatchKVStore, not the single-guard GuardedBatchKVStore: the
// atomic batch guards the identity claim key AND the name-index key
// together (see createRoleAtomic), because guarding the claim alone leaves
// two concurrent creates for DIFFERENT ids but the SAME tenant/name free to
// both pass their own (distinct) claim guards and both commit, silently
// racing the name index (go-qrdb#555 review, round 3).
func NewStore(store kvstore.KVStore, opts ...Option) (RoleServicer, error) {
	if store == nil {
		return nil, &StoreError{Op: "new", Detail: "kvstore must not be nil"}
	}
	s := &kvRoleStore{store: store}
	for _, opt := range opts {
		opt(s)
	}
	if s.atomicIdentity {
		if s.identity == nil {
			return nil, &StoreError{Op: "new", Detail: "WithAtomicIdentity requires WithIdentityIndex"}
		}
		if _, ok := store.(kvstore.MultiGuardedBatchKVStore); !ok {
			return nil, &StoreError{Op: "new", Detail: "WithAtomicIdentity requires a kvstore.MultiGuardedBatchKVStore-capable store"}
		}
	}
	if s.reconcilePollInterval <= 0 {
		s.reconcilePollInterval = defaultReconcilePollInterval
	}
	if s.reconcileWindow <= 0 {
		s.reconcileWindow = reconcileTimeout
	}
	return s, nil
}

// quotaReserver takes and gives back units of a tenant's quota. Reserve counts
// the objects held reports before the limit applies, and refuses with a
// *quota.ExceededError.
type quotaReserver interface {
	Reserve(ctx context.Context, tenantID string, resource quota.Resource, held func(context.Context) (int64, error)) error
	Release(ctx context.Context, tenantID string, resource quota.Resource)
}

// WithQuota holds every custom role the store creates to its tenant's role
// limit: a create reserves its slot before anything is written and gives it
// back when it fails, and a delete frees it. Built-in roles are not metered.
func WithQuota(q quotaReserver) Option {
	return func(s *kvRoleStore) {
		s.quota = q
	}
}

// countCustomRoles counts tenantID's roles, the built-in ones excluded.
func (s *kvRoleStore) countCustomRoles(ctx context.Context, tenantID string) (int64, error) {
	builtIn := make(map[string]bool)
	for _, canonical := range BuiltInRoles(tenantID) {
		id, err := s.store.Get(ctx, nameIndexKey(tenantID, canonical.Name))
		if err != nil {
			return 0, err
		}
		builtIn[string(id)] = true
	}
	var n int64
	err := s.store.Scan(ctx, keyPrefixTenant+tenantID+"/", func(_ string, id []byte) error {
		if !builtIn[string(id)] {
			n++
		}
		return nil
	})
	return n, err
}

// WithQuotaChecker returns a new kvRoleStore with the given quota.Checker
// applied. Passing nil disables quota enforcement.
func (s *kvRoleStore) WithQuotaChecker(checker quota.Checker) *kvRoleStore {
	s.quotaChecker = checker
	return s
}

// CreateRole creates a new role with a generated UUID. It validates the
// request, checks name uniqueness within the tenant via the secondary
// index, validates all permissions, and writes the primary record plus both
// indexes.
//
// When the store was built WithAtomicIdentity, the identity claim and all
// three writes commit as ONE guarded batch (see createRoleAtomic): a
// leadership change anywhere in the sequence leaves either everything or
// nothing, closing the interrupted-create window go-qrdb#555 found. Every
// other construction keeps the original three-proposal sequence below,
// unchanged, because folding the claim into one batch requires the claim's
// backing store to be the exact store this call writes to — true for a
// boot-confined identity index, not provable for a StoreResolver-backed one
// (see WithAtomicIdentity).
func (s *kvRoleStore) CreateRole(ctx context.Context, req *CreateRoleRequest) (created *Role, retErr error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	if req.Name == "" {
		return nil, &ValidationError{Field: "name", Reason: "must not be empty"}
	}
	// The name index keeps a name's bytes and the record's JSON replaces
	// invalid ones, so such a role is found under neither spelling.
	if !utf8.ValidString(req.Name) {
		return nil, &ValidationError{Field: "name", Reason: "not valid UTF-8"}
	}

	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = tenantid.System
	}

	if s.quotaChecker != nil {
		if err := s.quotaChecker.Check(ctx, tenantID, quota.ResourceRoles); err != nil {
			return nil, err
		}
	}

	// Validate all permissions.
	if err := validatePermissions(req.Permissions); err != nil {
		return nil, err
	}

	if err := validateFields(req.Attributes, &req.DisplayName, &req.Description, req.Metadata); err != nil {
		return nil, err
	}

	// A reserved name may be taken only by the canonical role it denotes.
	// Checked before any write, and before the name-uniqueness lookup, so a
	// malformed built-in is refused on its own terms rather than by whichever
	// conflict it happens to hit first.
	if IsSystemRoleName(req.Name) {
		if err := requireCanonicalSystemRole(tenantID, req); err != nil {
			return nil, err
		}
		// A built-in is exactly what the build defines, so it is no more
		// described at its create than by an update.
		if req.namesFields() {
			return nil, &SystemRoleImmutableError{ID: req.ID}
		}
	} else if isBuiltInRoleIDSpace(req.ID) {
		// Every built-in role of every tenant takes a deterministic id from
		// this space, and the id is claimed across tenants: a custom role
		// holding one would refuse the seeding of the tenant it belongs to,
		// a tenant that may not exist yet (Codex round 3 on #2075).
		return nil, &ValidationError{Field: "id", Reason: "the deterministic id space of the built-in roles is reserved"}
	}

	// Check name uniqueness via the secondary index.
	nameKey := nameIndexKey(tenantID, req.Name)
	existing, err := s.store.Get(ctx, nameKey)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "name index lookup", Err: err}
	}
	if existing != nil {
		return nil, &RoleNameExistsError{Name: req.Name, TenantID: tenantID}
	}

	now := time.Now().UTC()
	id := req.ID
	if id == "" {
		id = uuid.New().String()
	}
	r := &Role{
		ID:          id,
		Name:        req.Name,
		TenantID:    tenantID,
		Permissions: req.Permissions,
		// DERIVED, never supplied. The bootstrap seeding path reaches this
		// function through CreateRoleRequest, which has no System field, so
		// every built-in role used to be persisted with System: false and the
		// immutability guards in DeleteRole and UpdateRole never fired for a
		// single one of them (go-qrdb#17). Deriving it here is what makes the
		// flag true of the record on disk rather than only of the in-memory
		// value BuiltInRoles returns.
		System:      IsSystemRoleName(req.Name),
		Attributes:  fieldMap(req.Attributes),
		DisplayName: req.DisplayName,
		Description: req.Description,
		Metadata:    fieldMap(req.Metadata),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if r.Permissions == nil {
		r.Permissions = []permission.Permission{}
	}

	// CreateRoleRequest.ID is CALLER-SUPPLIED — the REST and gRPC surfaces
	// pass it straight through — so a duplicate id must be refused rather
	// than silently overwriting the record it collides with. This mirrors the
	// name-uniqueness check above; it is the id's equivalent.
	if req.ID != "" {
		clash, cerr := s.store.Get(ctx, primaryKey(r.ID))
		if cerr != nil {
			return nil, &StoreError{Op: "create", Detail: "id lookup", Err: cerr}
		}
		if clash != nil {
			return nil, &RoleIDExistsError{ID: r.ID, TenantID: tenantID}
		}
	}

	if s.quota != nil && !r.System {
		if err := s.quota.Reserve(ctx, tenantID, quota.ResourceRoles, func(ctx context.Context) (int64, error) {
			return s.countCustomRoles(ctx, tenantID)
		}); err != nil {
			return nil, err
		}
		// Deferred first, so it runs after the rollback below.
		defer func() {
			if retErr != nil {
				s.quota.Release(ctx, tenantID, quota.ResourceRoles)
			}
		}()
	}

	if s.atomicIdentity {
		return s.createRoleAtomic(ctx, r, tenantID, nameKey)
	}

	// CLAIM the id across ALL tenants before anything is written. The
	// per-tenant check above cannot see another tenant's store, and the
	// identity index is global: without a claim, a tenant could create a role
	// carrying ANOTHER tenant's role id, take over that id's index entry, and
	// silently redirect every by-id operation an administrator performs on it.
	// A conflict is reported as RoleIDExistsError naming the CALLER's tenant,
	// so the refusal does not disclose where the id already lives.
	claimToken, cerr := s.recordIdentity(ctx, r.ID, tenantID)
	if cerr != nil {
		var conflict *tenant.IdentityClaimConflictError
		if errors.As(cerr, &conflict) {
			return nil, &RoleIDExistsError{ID: r.ID, TenantID: tenantID}
		}
		return nil, &StoreError{Op: "create", Detail: "claim identity", Err: cerr}
	}

	// A tenant whose records live in its home store takes no claim (Record
	// returned no token), so there is no claim to fold the writes into; on a
	// store with a guarded batch they still commit as one (createRoleUnclaimed).
	if claimToken == "" && s.identity != nil {
		if guarded, ok := s.store.(kvstore.MultiGuardedBatchKVStore); ok && kvstore.HasGuardedBatch(s.store) {
			return s.createRoleUnclaimed(ctx, guarded, r, tenantID, nameKey)
		}
	}

	// EVERY failure after the claim releases it. Role ids are caller-supplied
	// names, not generated ones, so a transient write error that left the
	// claim behind would permanently burn an id the caller chose and cannot
	// recover: the record does not exist, so DeleteRole cannot reach it to
	// release the claim either.
	//
	// This is a deferred compensation on the named return rather than a
	// release at each write, so a write added later is covered by
	// construction. Hand-placed compensations are the sibling-maintainer
	// shape that produced this whole class of defect.
	// written records the keys this call actually put, in the order the
	// rollback must undo them: secondary indexes first, the primary last.
	// claimed records the name claim, which is released by a guarded delete
	// rather than with them: see releaseClaims.
	var written, claimed []string
	idBytes := []byte(r.ID)
	defer func() {
		if retErr != nil {
			// The name claim is released FIRST, as pkg/user's CreateUser
			// releases its handle claims: secondary indexes go before the
			// primary record.
			failures := s.releaseClaims(ctx, claimed, idBytes)
			s.rollbackFailedCreate(ctx, written, r.ID, tenantID, claimToken)
			// A claim we could not give back outlives this call and refuses
			// the name; reporting it as an ordinary create failure would
			// invite a retry that comes back "already exists" forever.
			if len(failures) > 0 {
				retErr = &IndexCompensationError{
					Op:       "create",
					ID:       r.ID,
					TenantID: tenantID,
					Cause:    retErr,
					Failures: failures,
				}
			}
		}
	}()

	// CLAIM the name before anything is written. The lookup above is only a
	// fast refusal: two creates can both pass it, and a plain Put of the name
	// index would let the later one take the name from the earlier role. The
	// claim is also the name index itself, so it is not written again below.
	taken, cerr := s.claimName(ctx, nameKey, idBytes, &claimed)
	if cerr != nil {
		return nil, &StoreError{Op: "create", Detail: "claim name index", Err: cerr}
	}
	if taken {
		return nil, &RoleNameExistsError{Name: req.Name, TenantID: tenantID}
	}

	data, err := marshalRole(r)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "marshal", Err: err}
	}

	// Write primary record. It is recorded LAST in `written` so the rollback
	// removes it last, keeping the record findable while its indexes are
	// cleaned up.
	//
	// Each key is recorded BEFORE its Put, not after it succeeds: a
	// replicated Put that reports an error (a raft proposal that timed out)
	// may still commit. Recording only successful writes left such a primary
	// behind with its name claim released, so every retry of this create was
	// refused "id already exists" while a lookup by name never found the
	// role (#1911). The id is claimed by this call, so the key is this call's
	// to delete whether or not the write landed.
	pk := primaryKey(r.ID)
	written = append([]string{pk}, written...)
	if err := s.store.Put(ctx, pk, data); err != nil {
		return nil, &StoreError{Op: "create", Detail: "put primary", Err: err}
	}

	// Write tenant index.
	tk := tenantIndexKey(tenantID, r.ID)
	written = append([]string{tk}, written...)
	if err := s.store.Put(ctx, tk, []byte(r.ID)); err != nil {
		return nil, &StoreError{Op: "create", Detail: "put tenant index", Err: err}
	}

	s.emitAudit(ctx, "create", "role:"+r.ID, map[string]any{
		"name":        r.Name,
		"tenantID":    tenantID,
		"permissions": len(r.Permissions),
	})

	return r, nil
}

// claimName claims nameKey for idBytes with PutIfAbsent, reporting
// taken=true when another role already holds the name. It mirrors pkg/user's
// claimHandle and claimNewHandle, and records the key in claimed on the same
// terms: when the claim succeeded, and ALSO when its answer was lost ("it may
// still commit"). An entry that commits after its create was rolled back
// otherwise names a role with no record and refuses the name forever. The
// rollback's guarded release (releaseClaims) removes the claim if it landed
// and nothing if it did not, or if another create now holds the name. A
// refused claim (the name is taken) and a store that cannot claim at all are
// the failures that are not recorded: neither wrote anything of ours.
func (s *kvRoleStore) claimName(ctx context.Context, nameKey string, idBytes []byte, claimed *[]string) (taken bool, err error) {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, ErrStoreNotAtomic
	}
	stored, err := atomicStore.PutIfAbsent(ctx, nameKey, idBytes)
	if err == nil && !stored {
		return true, nil
	}
	*claimed = append(*claimed, nameKey)
	return false, err
}

// releaseClaims gives back the name claims a failed create made, newest
// first, each with CompareAndDelete against this create's id, and returns
// every release that failed. It mirrors pkg/user's releaseClaims.
//
// The guard is the point. A plain delete would remove the entry of another
// create that legitimately took the name after this one's claim was
// abandoned; comparing against our own id makes the release a correct no-op
// in precisely that case, so a release that removed nothing is not a
// failure. Only a store error means the claim may still be ours.
func (s *kvRoleStore) releaseClaims(ctx context.Context, keys []string, idBytes []byte) []error {
	if len(keys) == 0 {
		return nil
	}
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		// Unreachable in practice: claimName needs the same interface, so a
		// non-atomic store fails there with ErrStoreNotAtomic and never
		// reaches here with keys to release. Reported rather than dropped
		// because "we could not release" is what this function exists to say.
		return []error{ErrStoreNotAtomic}
	}
	// Detached from the caller's cancellation, as rollbackFailedCreate is:
	// the failure being compensated is often a timeout or a cancellation.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	var failures []error
	for i := len(keys) - 1; i >= 0; i-- {
		if _, err := atomicStore.CompareAndDelete(cctx, keys[i], idBytes); err != nil {
			failures = append(failures, err)
		}
	}
	return failures
}

// createRoleAtomic commits the identity claim, the name-index claim, and all
// three writes (primary record, tenant index, name index) as ONE guarded
// batch, so a leadership change anywhere in the sequence leaves either
// everything or nothing — never the partial states go-qrdb#555 found (a
// claim with no record, or a record missing one of its indexes). It is
// reached only when the store was built WithAtomicIdentity; see that
// option's doc for the precondition it asserts on the caller's behalf and
// why this cannot be the only path.
//
// The batch guards BOTH the identity claim key and the name-index key,
// evaluated together via kvstore.MultiGuardedBatchKVStore. A single guard on
// the claim alone is exact for the deterministic built-in roles
// WithAtomicIdentity's callers seed (their id IS derived from their name, so
// the claim and the name denote the same collision) but not for an ordinary
// caller-supplied id: two concurrent creates with DIFFERENT ids and the SAME
// tenant/name would each satisfy their own distinct claim guard and both
// commit, with the second silently overwriting the name index while both
// primary records, tenant indexes, and claims remained — an id-guard-only
// design cannot see a same-name collision at all. Guarding the name key too
// closes that window for every caller, not only the built-in-role case.
//
// On a guard failure this reads back the occupied key and returns the SAME
// typed error CreateRole has always returned for that conflict
// (RoleIDExistsError for an id collision, RoleNameExistsError for a name
// collision). It does not itself decide whether a
// concurrent, identical built-in role's create should be treated as
// success: that determination requires comparing the existing record's full
// definition against a KNOWN-GOOD one, which only the caller minting that
// definition (pkg/firstboot, for the five built-in roles) can do honestly.
// Doing it here would let ANY caller holding roles:create adopt another
// tenant's or another actor's in-flight custom role by supplying its exact
// name and a guessed id — the provenance problem an earlier version of this
// function had.
func (s *kvRoleStore) createRoleAtomic(ctx context.Context, r *Role, tenantID, nameKey string) (*Role, error) {
	guarded, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		// Unreachable: NewStore refuses WithAtomicIdentity construction over a
		// store that does not implement this. Defensive rather than a panic if
		// that check is ever bypassed.
		return nil, &StoreError{Op: "create", Detail: "atomic identity requires a kvstore.MultiGuardedBatchKVStore"}
	}
	claimKVs, _, err := s.identity.PrepareClaim(tenant.IdentityRole, r.ID, tenantID)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "prepare claim", Err: err}
	}
	// A deletable tenant's claim is fenced against the tenant's teardown, as
	// Record's own is: a teardown that ran since this read refuses the batch
	// (go-qrdb#1786).
	fence, err := tenant.ClaimFenceGuards(ctx, s.identity, tenantID)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "fence claim", Err: err}
	}
	data, err := marshalRole(r)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "marshal", Err: err}
	}
	pk := primaryKey(r.ID)
	tk := tenantIndexKey(tenantID, r.ID)
	guards := []kvstore.Guard{
		{Key: claimKVs[0].Key},
		{Key: nameKey},
	}
	writes := append([]kvstore.KV{}, claimKVs...)
	writes = append(writes,
		kvstore.KV{Key: pk, Value: data},
		kvstore.KV{Key: tk, Value: []byte(r.ID)},
		kvstore.KV{Key: nameKey, Value: []byte(r.ID)},
	)
	guards = append(guards, fence...)

	applied, err := guarded.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		if errors.Is(err, kvstore.ErrNotApplied) {
			// A definite refusal — no leader to propose it, no transaction
			// subsystem — wrote nothing. Reconciling would only poll for a
			// write that cannot appear.
			return nil, &StoreError{Op: "create", Detail: "atomic create", Err: err}
		}
		return s.reconcileAmbiguousCreate(ctx, r, writes, err)
	}
	if !applied {
		// A fence that cannot be read is the error, not a uniqueness
		// conflict: the refusal may be the teardown's (Codex round 3 on #2075).
		moved, merr := tenant.ClaimFenceMoved(ctx, s.store, fence)
		if merr != nil {
			return nil, &StoreError{Op: "create", Detail: "fence claim", Err: merr}
		}
		if moved {
			return nil, &StoreError{Op: "create", Detail: "fence claim", Err: tenant.ErrIdentityTenantRetiring}
		}
		return nil, s.diagnoseAtomicGuardFailure(ctx, r, tenantID, claimKVs[0].Key, nameKey)
	}

	s.emitAudit(ctx, "create", "role:"+r.ID, map[string]any{
		"name":        r.Name,
		"tenantID":    tenantID,
		"permissions": len(r.Permissions),
	})
	return r, nil
}

// createRoleUnclaimed commits a role whose id the identity index placed in
// its tenant's home store without a claim: the primary record, the tenant
// index and the name index go in ONE guarded batch, guarded on the primary
// and the name being absent. Written one by one, a leadership change between
// the name claim and the tenant index left a name claim and a primary the
// failed compensation could not remove, refusing the name forever (Codex
// round 5 on #2075). A refused guard and a lost response are read back as
// createRoleAtomic reads them.
func (s *kvRoleStore) createRoleUnclaimed(ctx context.Context, guarded kvstore.MultiGuardedBatchKVStore, r *Role, tenantID, nameKey string) (*Role, error) {
	data, err := marshalRole(r)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "marshal", Err: err}
	}
	pk := primaryKey(r.ID)
	writes := []kvstore.KV{
		{Key: pk, Value: data},
		{Key: tenantIndexKey(tenantID, r.ID), Value: []byte(r.ID)},
		{Key: nameKey, Value: []byte(r.ID)},
	}
	applied, err := guarded.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: pk}, {Key: nameKey}}, writes)
	if err != nil {
		if errors.Is(err, kvstore.ErrNotApplied) {
			return nil, &StoreError{Op: "create", Detail: "atomic create", Err: err}
		}
		return s.reconcileAmbiguousCreate(ctx, r, writes, err)
	}
	if !applied {
		return nil, s.diagnoseAtomicGuardFailure(ctx, r, tenantID, pk, nameKey)
	}
	s.emitAudit(ctx, "create", "role:"+r.ID, map[string]any{
		"name":        r.Name,
		"tenantID":    tenantID,
		"permissions": len(r.Permissions),
	})
	return r, nil
}

// diagnoseAtomicGuardFailure reads back each key createRoleAtomic guarded to
// report the SAME typed conflict error CreateRole has always returned for
// that condition. PutAllIfAllUnchanged reports only that at least one guard
// did not hold, not which one, so this issues plain reads — outside the
// failed transaction, causing no new ambiguity — to find the occupied key.
//
// The identity claim is checked first, matching pkg/user's equivalent: an id
// collision is the condition go-qrdb#555 added guarding for, checked ahead
// of the pre-existing name collision so this fix does not change which error
// a caller already handling RoleNameExistsError sees for that unrelated,
// pre-existing conflict.
//
// The read-back is POLLED (pollVisible), bounded by s.reconcileWindow. The
// state machine refused the guard because the winner's keys were committed,
// but under cmd/qrdbd's boot-time StaleRead this node may not have applied
// them yet: a single read would find every key absent and hand the losing
// first-boot node a generic failure instead of the typed already-exists
// error firstboot resolves idempotently.
func (s *kvRoleStore) diagnoseAtomicGuardFailure(ctx context.Context, r *Role, tenantID, claimKey, nameKey string) error {
	dctx, cancel := context.WithTimeout(ctx, s.reconcileWindow)
	defer cancel()
	var occupied error
	s.pollVisible(dctx, func() bool {
		switch {
		case s.keyPresent(dctx, claimKey):
			occupied = &RoleIDExistsError{ID: r.ID, TenantID: tenantID}
		case s.keyPresent(dctx, nameKey):
			occupied = &RoleNameExistsError{Name: r.Name, TenantID: tenantID}
		}
		return occupied != nil
	})
	if occupied != nil {
		return occupied
	}
	// Defensive: the guard reported failure but every guarded key stayed
	// absent for the whole window — most plausibly a concurrent release
	// racing these reads. Report the generic conflict rather than fabricating
	// a more specific one no read could confirm.
	return &StoreError{Op: "create", Detail: "atomic create guard failed"}
}

// keyPresent reports whether key currently holds a value on this node.
func (s *kvRoleStore) keyPresent(ctx context.Context, key string) bool {
	v, err := s.store.Get(ctx, key)
	return err == nil && v != nil
}

// reconcileAmbiguousCreate handles a PutAllIfAllUnchanged error whose outcome
// is UNKNOWN per that method's own contract: the proposal may have committed
// and only the response been lost. An error marked kvstore.ErrNotApplied is
// not unknown and never reaches here; createRoleAtomic returns it at once. It reads every key the batch would have
// written and treats the create as successful ONLY when every single one
// holds exactly the bytes this call would have written — never on the
// primary key alone, so a store that applied some of the batch's writes but
// not all of them (unreachable for a truly atomic store, but not something
// this function should assume without checking) is reported as a failure
// rather than a false success. Any other outcome returns a StoreError whose
// Err is the original cause, so errors.Is/As classification upstream (a
// NotLeader, say) still reaches it through Unwrap.
//
// A successful reconciliation emits the SAME create audit event the normal
// success path does. The batch committed durably either way — only the
// response describing it was lost — and skipping the event here would let a
// privileged role exist with no audit trail whenever that happens.
//
// The read-back and the audit emission run on a context DERIVED from ctx via
// context.WithoutCancel plus its own bound (s.reconcileWindow), not on ctx
// itself. The ambiguous outcome this function exists to resolve very often
// IS ctx already being done — a deadline exceeded or a cancellation is
// exactly the shape of "the response never arrived" — and reusing that same
// ctx for the reads would then fail EVERY read immediately, always
// reporting the create as failed and never emitting the audit event this
// function was added to guarantee. context.WithoutCancel preserves ctx's
// VALUES (tenant, auth, tracing) while dropping its cancellation, matching
// the compensation contexts CreateRole's own rollback path already uses.
//
// The read-back RETRIES on s.reconcilePollInterval until s.reconcileWindow
// elapses, rather than reading once (go-qrdb#555 review, round 4): cmd/qrdbd
// deliberately reads the boot-time role/user stores via StaleRead — the
// local state machine's own applied state, not a linearizable ReadIndex —
// to avoid a startup deadlock before the ReadIndex pipeline is warmed up.
// A proposal whose response was lost can therefore be committed to the Raft
// log but not yet visible to a StaleRead on THIS node for a brief window
// while local apply catches up; one immediate read during exactly that
// window would see stale/absent values and report a failure — and skip the
// audit event — for a create that in fact just committed. Retrying gives
// local apply the window it needs: a write that will never appear still
// times out and reports failure once s.reconcileWindow elapses, correctly.
func (s *kvRoleStore) reconcileAmbiguousCreate(ctx context.Context, r *Role, writes []kvstore.KV, cause error) (*Role, error) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileWindow)
	defer cancel()
	if !s.pollVisible(rctx, func() bool { return s.reconcileWritesMatch(rctx, writes) }) {
		return nil, &StoreError{Op: "create", Detail: "atomic create", Err: cause}
	}
	s.emitAudit(rctx, "create", "role:"+r.ID, map[string]any{
		"name":           r.Name,
		"tenantID":       r.TenantID,
		"permissions":    len(r.Permissions),
		"reconciliation": "ambiguous_response",
	})
	return r, nil
}

// pollVisible calls visible every s.reconcilePollInterval until it reports
// true or ctx is done, and reports whether it did. Both read-backs after an
// atomic create go through it — reconciling a lost response, and diagnosing a
// refused guard — because both read THIS node's applied state, which under
// cmd/qrdbd's boot-time StaleRead can lag the commit the read is about.
func (s *kvRoleStore) pollVisible(ctx context.Context, visible func() bool) bool {
	ticker := time.NewTicker(s.reconcilePollInterval)
	defer ticker.Stop()
	for {
		if visible() {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

// reconcileWritesMatch reports whether every write's key currently holds
// exactly the bytes that write would have stored.
func (s *kvRoleStore) reconcileWritesMatch(ctx context.Context, writes []kvstore.KV) bool {
	for _, w := range writes {
		got, err := s.store.Get(ctx, w.Key)
		if err != nil || !bytes.Equal(got, w.Value) {
			return false
		}
	}
	return true
}

// GetRole retrieves a role by its globally unique ID.
func (s *kvRoleStore) GetRole(ctx context.Context, id string) (*Role, error) {
	r, _, err := s.loadRole(ctx, id)
	return r, err
}

// loadRole is GetRole that also returns the stored bytes the role was decoded
// from, which are what a write of that role commits against (putRole).
func (s *kvRoleStore) loadRole(ctx context.Context, id string) (*Role, []byte, error) {
	if id == "" {
		return nil, nil, &ValidationError{Field: "id", Reason: "must not be empty"}
	}

	data, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return nil, nil, newStoreError("get", "primary lookup", err)
	}
	if data == nil {
		return nil, nil, &RoleNotFoundError{ID: id}
	}

	var r Role
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, nil, &StoreError{Op: "get", Detail: "unmarshal", Err: err}
	}
	// DERIVED on every read, from the registry as it stands right now — see
	// Role.RetiredPermissions. GetRoleByName, ListRoles and ResolvePermissions
	// all funnel through here, so the drift signal reaches every read surface
	// from one place.
	r.RetiredPermissions = RetiredPermissions(r.Permissions)
	// Tenant ownership: a non-system caller may only read roles in its own
	// tenant. The system tenant (admin and internal RBAC permission
	// resolution, which runs under the identity's own tenant) reads any role.
	// This closes a cross-tenant role-metadata read in the shared
	// (prefix-isolation) store; barrier-isolated tenants are already
	// physically isolated by the routing layer. GetRoleByName and
	// ResolvePermissions both funnel through here, so they inherit the check.
	if ctxTenant := tenant.FromContext(ctx); !tenantid.IsSystem(ctxTenant) && r.TenantID != ctxTenant {
		return nil, nil, &RoleNotFoundError{ID: id}
	}
	return &r, data, nil
}

// GetRoleByName resolves a role name within a tenant via the secondary
// index, then fetches the primary record. The record decides: an index entry
// whose role carries another name (a rename in progress, or one whose cleanup
// failed) is reported as not found.
func (s *kvRoleStore) GetRoleByName(ctx context.Context, tenantID, name string) (*Role, error) {
	r, _, err := s.loadRoleByName(ctx, tenantID, name)
	return r, err
}

// loadRoleByName is GetRoleByName that also returns the stored bytes, as
// loadRole does.
func (s *kvRoleStore) loadRoleByName(ctx context.Context, tenantID, name string) (*Role, []byte, error) {
	if name == "" {
		return nil, nil, &ValidationError{Field: "name", Reason: "must not be empty"}
	}
	if tenantID == "" {
		tenantID = tenantid.System
	}

	idBytes, err := s.store.Get(ctx, nameIndexKey(tenantID, name))
	if err != nil {
		return nil, nil, newStoreError("get_by_name", "index lookup", err)
	}
	if idBytes == nil {
		return nil, nil, &RoleNotFoundError{ID: tenantID + "/" + name}
	}

	r, data, err := s.loadRole(ctx, string(idBytes))
	if err != nil {
		return nil, nil, err
	}
	if r.Name != name {
		return nil, nil, &RoleNotFoundError{ID: tenantID + "/" + name}
	}
	return r, data, nil
}

// RepairIndexes writes the name and tenant index entries of a role whose
// primary record is stored but whose indexes are missing. A create can leave
// that state behind: its primary Put reported an error but committed, and its
// rollback could not remove the primary (#1911). Without the name index the
// role is invisible to GetRoleByName and its name is free for another create.
//
// r must name the stored record: its id, name and tenant are checked against
// the primary before anything is written. A name index that already points to
// r.ID is kept; one that points to another id is refused with
// *RoleNameExistsError. Any read or write fault is returned: a nil error means
// both indexes pointed to r.ID while the record carried the name.
//
// On a store with a guarded batch both entries are written in one step that
// requires the record to be the one the repair read. A rename or a delete that
// comes first refuses the step, and the repair writes nothing.
//
// On any other store the repair claims the name index and then the tenant
// index, and reads the record again after each. It gives back what it wrote
// when the record no longer carries the name or is marked for deletion. The
// steps are separate, so a repair cannot promise that for an entry it stopped
// after or failed to give back, which it returns as an error, nor for a record
// that changes after the last read. A delete that runs then removes both
// entries, and a rename removes the name entry or reports it as
// *IndexCompensationError.
//
// A role marked for deletion is refused with *RoleDeletingError.
func (s *kvRoleStore) RepairIndexes(ctx context.Context, r *Role) error {
	if r == nil || r.ID == "" || r.Name == "" {
		return &ValidationError{Field: "role", Reason: "id and name must not be empty"}
	}
	tenantID := r.TenantID
	if tenantID == "" {
		tenantID = tenantid.System
	}

	pk := primaryKey(r.ID)
	data, err := s.store.Get(ctx, pk)
	if err != nil {
		return newStoreError("repair_indexes", "primary lookup", err)
	}
	if data == nil {
		return &RoleNotFoundError{ID: r.ID}
	}
	var stored Role
	if err := json.Unmarshal(data, &stored); err != nil {
		return &StoreError{Op: "repair_indexes", Detail: "unmarshal", Err: err}
	}
	if stored.Name != r.Name || stored.TenantID != tenantID {
		return &ValidationError{Field: "role", Reason: "does not match the stored record under its id"}
	}
	// The delete removes the entries before the record, so entries written for
	// a marked record would outlive it.
	if stored.Deleting {
		return &RoleDeletingError{ID: r.ID, Op: "repaired"}
	}

	guarded, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	if !ok && s.atomicIdentity {
		// Unreachable: NewStore refuses WithAtomicIdentity over a store
		// without guarded batches.
		return &StoreError{Op: "repair_indexes", Detail: "atomic identity requires a kvstore.MultiGuardedBatchKVStore"}
	}
	err = kvstore.ErrAtomicWriteUnsupported
	if ok && (s.atomicIdentity || kvstore.HasGuardedBatch(s.store)) {
		err = s.repairInOneBatch(ctx, guarded, data, &stored)
	}
	// A store can offer the batch and its engine refuse it; that refusal
	// wrote nothing, so the single keys follow it.
	if errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		err = s.repairByKey(ctx, &stored)
	}
	if err != nil {
		return err
	}

	s.emitAudit(ctx, "repair_indexes", "role:"+r.ID, map[string]any{
		"name":     r.Name,
		"tenantID": tenantID,
	})
	return nil
}

// repairInOneBatch is RepairIndexes on a store with a guarded batch. data is
// the record of r as it was read.
func (s *kvRoleStore) repairInOneBatch(ctx context.Context, store kvstore.MultiGuardedBatchKVStore, data []byte, r *Role) error {
	nameKey, idBytes := nameIndexKey(r.TenantID, r.Name), []byte(r.ID)
	held, err := s.store.Get(ctx, nameKey)
	if err != nil {
		return newStoreError("repair_indexes", "name index lookup", err)
	}
	if held != nil && !bytes.Equal(held, idBytes) {
		return &RoleNameExistsError{Name: r.Name, TenantID: r.TenantID}
	}
	guards := []kvstore.Guard{{Key: primaryKey(r.ID), Value: data}, {Key: nameKey, Value: held}}
	writes := []kvstore.KV{{Key: tenantIndexKey(r.TenantID, r.ID), Value: idBytes}, {Key: nameKey, Value: idBytes}}
	applied, err := store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		return &StoreError{Op: "repair_indexes", Detail: "atomic index write", Err: err}
	}
	if applied {
		return nil
	}
	// The record or the name index changed. Only a concurrent repair of the
	// same record is a success: it wrote both entries in its own batch.
	now, err := s.store.Get(ctx, primaryKey(r.ID))
	if err != nil {
		return newStoreError("repair_indexes", "primary lookup", err)
	}
	if !bytes.Equal(now, data) {
		return errRepairOvertaken()
	}
	return s.requireNameIndexHeldBy(ctx, nameKey, r, r.TenantID)
}

// repairByKey is RepairIndexes on a store without a guarded batch.
func (s *kvRoleStore) repairByKey(ctx context.Context, r *Role) error {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return ErrStoreNotAtomic
	}
	nameKey, idBytes := nameIndexKey(r.TenantID, r.Name), []byte(r.ID)
	claimed, err := atomicStore.PutIfAbsent(ctx, nameKey, idBytes)
	if err != nil {
		return &StoreError{Op: "repair_indexes", Detail: "claim name index", Err: err}
	}
	if !claimed {
		if err := s.requireNameIndexHeldBy(ctx, nameKey, r, r.TenantID); err != nil {
			return err
		}
	}
	var written []string
	if claimed {
		written = append(written, nameKey)
	}
	if err := s.confirmRepair(ctx, r.ID, nameKey, written, idBytes); err != nil {
		return err
	}
	tenantKey := tenantIndexKey(r.TenantID, r.ID)
	added, err := atomicStore.PutIfAbsent(ctx, tenantKey, idBytes)
	if err != nil {
		return &StoreError{Op: "repair_indexes", Detail: "put tenant index", Err: err}
	}
	if !added {
		return nil
	}
	// A delete reads the entries after its mark. A record without the mark
	// here means that a later delete finds both.
	return s.confirmRepair(ctx, r.ID, nameKey, append(written, tenantKey), idBytes)
}

// confirmRepair returns nil while the record of the role id carries the name
// that nameKey indexes and is not marked for deletion. Otherwise it gives the
// entries back that the repair wrote, and reports the repair as overtaken.
func (s *kvRoleStore) confirmRepair(ctx context.Context, id, nameKey string, written []string, idBytes []byte) error {
	carried, deleting, err := s.recordCarries(ctx, id, nameKey)
	if err != nil {
		return newStoreError("repair_indexes", "primary lookup after the claim", err)
	}
	if carried && !deleting {
		return nil
	}
	overtaken := errRepairOvertaken()
	overtaken.Err = errors.Join(s.releaseClaims(ctx, written, idBytes)...)
	return overtaken
}

// errRepairOvertaken reports a repair whose record changed after it was read.
func errRepairOvertaken() *StoreError {
	return &StoreError{Op: "repair_indexes", Detail: "primary record changed during the repair"}
}

// recordCarries reports whether the record of the role id is stored and
// carries the name that nameKey indexes, and whether it is marked Deleting.
func (s *kvRoleStore) recordCarries(ctx context.Context, id, nameKey string) (carried, deleting bool, err error) {
	stored, err := s.storedRole(ctx, id)
	if err != nil || stored == nil {
		return false, false, err
	}
	return nameIndexKey(stored.TenantID, stored.Name) == nameKey, stored.Deleting, nil
}

// storedRole reads the record of the role id. It is nil when there is none.
func (s *kvRoleStore) storedRole(ctx context.Context, id string) (*Role, error) {
	data, err := s.store.Get(ctx, primaryKey(id))
	if err != nil || data == nil {
		return nil, err
	}
	stored := &Role{}
	if err := json.Unmarshal(data, stored); err != nil {
		return nil, err
	}
	return stored, nil
}

// requireNameIndexHeldBy returns nil when nameKey points to r.ID,
// *RoleNameExistsError when it points to another role, and an error when it
// is absent or cannot be read.
func (s *kvRoleStore) requireNameIndexHeldBy(ctx context.Context, nameKey string, r *Role, tenantID string) error {
	held, err := s.store.Get(ctx, nameKey)
	if err != nil {
		return newStoreError("repair_indexes", "name index lookup", err)
	}
	switch {
	case bytes.Equal(held, []byte(r.ID)):
		return nil
	case held != nil:
		return &RoleNameExistsError{Name: r.Name, TenantID: tenantID}
	default:
		return &StoreError{Op: "repair_indexes", Detail: "name index entry removed during the repair"}
	}
}

// UpdateRole applies partial updates to an existing role. An empty Name, and
// a nil value of any other field, means no change; an empty descriptive field
// clears it (see UpdateRoleRequest). The whole request is validated before the
// first write.
//
// The update commits against the record it read. When another writer changed
// that record first, the update reads it again, repeats every check and
// applies the request again, at most roleWriteAttempts times and within one
// reconcileWindow, so two updates of different fields both land. Only a write
// that is proven not made is repeated. One whose answer was lost and that the
// record does not confirm is returned as an error: it may have committed, or
// may still commit.
//
// On a store with a guarded batch a rename writes the record and both name
// index entries as one step (putRenamedRole). On any other store it claims the
// new name before the record is written and gives the old one up only after
// (putClaimedRename), so the role is found under its name whichever write
// fails. An index entry the rename could not remove, or could not prove to be
// its own to remove, stays and is reported as *IndexCompensationError.
//
// A system role is immutable in both its name and its grants: it cannot be
// renamed, no role can be renamed into its name, and its permission set cannot
// be replaced. That is the contract docs/firstboot/user.md states to operators
// — "they are undeletable and their permissions are fixed. Create additional
// roles instead" — and docs/firstboot/architecture.md repeats as a non-goal.
// Only ordinary roles are updatable.
func (s *kvRoleStore) UpdateRole(ctx context.Context, req *UpdateRoleRequest) (*Role, error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	if req.ID == "" {
		return nil, &ValidationError{Field: "id", Reason: "must not be empty"}
	}

	bounded, cancel := context.WithTimeout(ctx, s.reconcileWindow)
	defer cancel()
	for attempt := 1; ; attempt++ {
		updated, again, err := s.updateRoleOnce(bounded, req)
		if !again || attempt == roleWriteAttempts {
			return updated, err
		}
		if waitErr := s.waitToRetry(bounded, "update"); waitErr != nil {
			if ctx.Err() != nil {
				return nil, waitErr
			}
			// The update's own time is used up: answer as after the last
			// attempt, with the number that were made.
			var conflict *tenant.ConcurrentUpdateError
			if errors.As(err, &conflict) {
				conflict.Attempts = attempt
			}
			return nil, err
		}
	}
}

// updateRoleOnce is one attempt of UpdateRole. again reports that the attempt
// wrote nothing because the role was changing underneath it, and err is then
// the answer to give when no attempt is left.
func (s *kvRoleStore) updateRoleOnce(ctx context.Context, req *UpdateRoleRequest) (updated *Role, again bool, err error) {
	existing, base, err := s.loadRole(ctx, req.ID)
	if err != nil {
		return nil, false, err
	}
	// The record's JSON replaces invalid UTF-8 in an id; its keys hold the id
	// as the request spells it, and the writes below go to those keys.
	existing.ID = req.ID
	prior := *existing
	nameChanged, err := checkRoleUpdate(existing, req)
	if err != nil {
		return nil, false, err
	}

	if nameChanged {
		held, err := s.store.Get(ctx, nameIndexKey(existing.TenantID, req.Name))
		if err != nil {
			return nil, false, &StoreError{Op: "update", Detail: "name index check", Err: err}
		}
		if held != nil {
			// This role's own id under the name is another rename of it in
			// progress, to this name or away from it. Its entry is never
			// adopted, because that rename may still remove it: look again.
			return nil, bytes.Equal(held, []byte(existing.ID)), &RoleNameExistsError{Name: req.Name, TenantID: existing.TenantID}
		}
		existing.Name = req.Name
	}
	if req.Permissions != nil {
		existing.Permissions = req.Permissions
	}
	req.applyFields(existing)
	existing.UpdatedAt = time.Now().UTC()

	var outcome putOutcome
	if nameChanged {
		outcome, err = s.renameRole(ctx, base, existing, prior.Name)
	} else {
		outcome, err = s.putRole(ctx, base, existing, "update")
	}
	if outcome != putCommitted {
		// Only a write that is proven to have lost is computed again. One
		// whose outcome is open may have landed before a later change, which
		// a second application would undo.
		return nil, outcome == putLost, err
	}

	attrs := map[string]any{
		"name":                existing.Name,
		"tenantID":            existing.TenantID,
		"name_changed":        nameChanged,
		"permissions_changed": req.Permissions != nil,
		"permissions":         len(existing.Permissions),
	}
	auditFieldChanges(attrs, &prior, existing)
	// Detached from the caller's cancellation, which is often why a committed
	// write lost its answer: the change is audited either way, within a time
	// limit of its own. The index is finished by now, so a slow audit sink
	// holds no name.
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileWindow)
	defer cancel()
	s.emitAudit(actx, "update", "role:"+existing.ID, attrs)

	if err != nil {
		return nil, false, err
	}
	return existing, false, nil
}

// renameRole is putRole for a rename: r carries the new name, and oldName is
// the one its record still has. It writes one batch where the store takes it
// and single keys where it does not. A store can offer the batch and its
// engine refuse it; that refusal wrote nothing, so the single keys follow it.
//
// putCommitted with an error means that the role was renamed and its old
// name's entry is left.
func (s *kvRoleStore) renameRole(ctx context.Context, base []byte, r *Role, oldName string) (putOutcome, error) {
	oldKey := nameIndexKey(r.TenantID, oldName)
	held, err := s.store.Get(ctx, oldKey)
	if err != nil {
		return putFailed, &StoreError{Op: "update", Detail: "old name index lookup", Err: err}
	}
	old := kvstore.Guard{Key: oldKey, Value: held}

	batch, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	if ok && (s.atomicIdentity || kvstore.HasGuardedBatch(s.store)) {
		outcome, err := s.putRenamedRole(ctx, batch, base, r, old)
		if outcome != putFailed || !errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
			return outcome, err
		}
	}
	return s.putClaimedRename(ctx, base, r, old)
}

// putClaimedRename is renameRole on a store without a guarded batch: it claims
// the new name, writes the record and then removes the old name's entry.
//
// By the rule of kvRoleStore it gives its claim back when its record write can
// no longer commit, and removes the old entry when that write is made. In
// every other case the entry stays and is reported.
func (s *kvRoleStore) putClaimedRename(ctx context.Context, base []byte, r *Role, old kvstore.Guard) (putOutcome, error) {
	idBytes := []byte(r.ID)
	var claimed []string
	taken, err := s.claimName(ctx, nameIndexKey(r.TenantID, r.Name), idBytes, &claimed)
	if err != nil {
		claimErr := &StoreError{Op: "update", Detail: "claim new name index", Err: err}
		if len(claimed) == 0 || errors.Is(err, kvstore.ErrNotApplied) {
			return putFailed, claimErr
		}
		return putFailed, entriesLeft(r, claimErr, err)
	}
	if taken {
		return putLost, &RoleNameExistsError{Name: r.Name, TenantID: r.TenantID}
	}

	outcome, err := s.putRole(ctx, base, r, "update")
	switch outcome {
	case putCommitted:
		return putCommitted, s.releaseOldName(ctx, r, old)
	case putLost, putFailed:
		// Proven not written. A claim that cannot be given back refuses the
		// name to everyone, so it is reported and the write not repeated.
		if failures := s.releaseClaims(ctx, claimed, idBytes); len(failures) > 0 {
			return putFailed, entriesLeft(r, &StoreError{
				Op:     "update",
				Detail: "the role was not renamed, and the claim of its new name was not given back",
				Err:    textOf(err),
			}, failures...)
		}
		return outcome, err
	default:
		// The record may carry either name, now or later: both entries stay.
		return outcome, entriesLeft(r, err, err)
	}
}

// releaseOldName removes old, the index entry of the name r has just given
// up, as it was read before the record was written. An entry that pointed to
// r then is removed on the bytes read, and only after a fresh read of the
// record shows that the role is stored under another name: see
// requireNameGivenUp. An entry that was absent then and points to r now is
// either a repair's or the claim of a later rename back to the name. Every
// entry that points to r and is not proven to be r's old one stays and is
// reported. An entry that points to another role is that role's and stays.
//
// It runs on a store without a guarded batch, where one short window is left:
// the read of the record and the removal are two steps, and a request claims
// its name before it writes its record. An entry claimed for the same id and
// name whose record that read does not show yet has the same bytes as the old
// one and is removed in its place.
func (s *kvRoleStore) releaseOldName(ctx context.Context, r *Role, old kvstore.Guard) error {
	idBytes := []byte(r.ID)
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	var failures []error
	switch {
	case bytes.Equal(old.Value, idBytes):
		if err := s.requireNameGivenUp(rctx, r.ID, old.Key); err != nil {
			failures = []error{err}
		} else {
			failures = s.releaseClaims(ctx, []string{old.Key}, idBytes)
		}
	case old.Value == nil:
		held, err := s.store.Get(rctx, old.Key)
		if err != nil {
			failures = []error{err}
		} else if bytes.Equal(held, idBytes) {
			failures = []error{&StoreError{Op: "update", Detail: "the old name index entry was written during the rename"}}
		}
	}
	if len(failures) == 0 {
		return nil
	}
	return entriesLeft(r, &StoreError{
		Op:     "update",
		Detail: "the role was renamed, but its old name index entry was not removed",
		Err:    textOf(errors.Join(failures...)),
	}, failures...)
}

// requireNameGivenUp returns nil when the record of the role id is stored and
// carries another name than the one nameKey indexes. An absent record proves
// nothing: a create claims the name before it writes the record, and its
// claim holds the same id.
func (s *kvRoleStore) requireNameGivenUp(ctx context.Context, id, nameKey string) error {
	stored, err := s.storedRole(ctx, id)
	switch {
	case err != nil:
		return err
	case stored == nil:
		return &StoreError{Op: "update", Detail: "the role record is gone, and the old name index entry may be another request's"}
	case nameIndexKey(stored.TenantID, stored.Name) == nameKey:
		return &StoreError{Op: "update", Detail: "the role record carries the old name again"}
	default:
		return nil
	}
}

// entriesLeft reports a rename of r that ended with cause and left a name
// index entry that r's record may not carry.
func entriesLeft(r *Role, cause error, failures ...error) error {
	return &IndexCompensationError{
		Op: "update", ID: r.ID, TenantID: r.TenantID, Cause: cause, Failures: failures,
	}
}

// putRenamedRole is putRole for a rename on a store with a guarded batch. One
// batch writes the record while it still holds base, claims r's new name
// while it is free, and removes old, the entry of the name r gives up. The
// batch is guarded by old as it was read, absence too, so that an entry
// written meanwhile is not missed. An entry that does not point to r is not
// r's to remove and stays. putLost means that a guard refused the batch: the
// record or one of the entries changed.
func (s *kvRoleStore) putRenamedRole(ctx context.Context, store kvstore.MultiGuardedBatchKVStore, base []byte, r *Role, old kvstore.Guard) (putOutcome, error) {
	data, err := marshalRole(r)
	if err != nil {
		return putFailed, &StoreError{Op: "update", Detail: "marshal", Err: err}
	}
	idBytes := []byte(r.ID)
	pk, newKey := primaryKey(r.ID), nameIndexKey(r.TenantID, r.Name)
	guards := []kvstore.Guard{{Key: pk, Value: base}, {Key: newKey}, old}
	writes := []kvstore.KV{{Key: pk, Value: data}, {Key: newKey, Value: idBytes}}
	if bytes.Equal(old.Value, idBytes) {
		writes = append(writes, kvstore.KV{Key: old.Key, Delete: true})
	}

	applied, err := store.PutAllIfAllUnchanged(ctx, guards, writes)
	switch {
	case err == nil && applied:
		return putCommitted, nil
	case err == nil:
		return putLost, lostRoleWrite(r.TenantID, "update")
	case errors.Is(err, kvstore.ErrNotApplied):
		return putFailed, &StoreError{Op: "update", Detail: "atomic rename", Err: err}
	}

	// The outcome is open. The batch is one step, so the record alone can
	// confirm it. A record that does not is read again until the window ends,
	// for the reasons reconcileAmbiguousCreate gives, or until another change
	// has replaced it. No entry needs a repair: the batch moves both or none.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileWindow)
	defer cancel()
	outcome := putUnknown
	s.pollVisible(rctx, func() bool {
		stored, rerr := s.store.Get(rctx, pk)
		switch {
		case rerr != nil || bytes.Equal(stored, base):
			outcome = putUnknown
		case bytes.Equal(stored, data):
			outcome = putCommitted
		default:
			outcome = putOvertaken
		}
		return outcome != putUnknown
	})
	if outcome == putCommitted {
		return putCommitted, nil
	}
	return outcome, &StoreError{Op: "update", Detail: "atomic rename, outcome unknown", Err: err}
}

// checkRoleUpdate decides whether req may be applied to existing, before
// anything is written, and reports whether it renames the role.
func checkRoleUpdate(existing *Role, req *UpdateRoleRequest) (nameChanged bool, err error) {
	if existing.Deleting {
		return false, &RoleDeletingError{ID: existing.ID, Op: "updated"}
	}
	// Refused as at create: the index and the record would disagree.
	if !utf8.ValidString(req.Name) {
		return false, &ValidationError{Field: "name", Reason: "not valid UTF-8"}
	}

	nameChanged = req.Name != "" && req.Name != existing.Name

	// The two halves of ONE invariant: the name a role carries and the System
	// flag stored on it must never disagree, because IsSystemRoleName is what
	// CreateRole derives the flag from. Renaming is the only operation that
	// can pull them apart, so it is guarded from both directions.
	//
	// Renaming a system role AWAY from its canonical name would strand a
	// record with System: true under a name nothing recognises, and would
	// silently break the RBAC authorizer's name-resolved controls — the SO
	// deny-list (FIPS 140-3 AS10.03) and the strict-separation-of-duties Owner
	// strip both reach the role through its name. UpdateRole's doc comment has
	// claimed this guard exists since the package was written; until
	// go-qrdb#17 it did not.
	if nameChanged && existing.System {
		return false, &SystemRoleImmutableError{ID: existing.ID, Op: "renamed"}
	}

	// Renaming an ordinary role INTO a canonical name is the same divergence
	// from the other side: the record would carry a reserved name while its
	// stored System flag stayed false, so DeleteRole would happily remove the
	// role the authorizer had begun resolving by that name. Name uniqueness
	// blocks this whenever the built-in already exists, which is exactly why
	// it must be refused explicitly for the tenants where it does not.
	if nameChanged && IsSystemRoleName(req.Name) {
		return false, &ValidationError{
			Field:  "name",
			Reason: "system role names are reserved and cannot be taken by renaming: " + req.Name,
		}
	}

	// A system role's GRANTS are fixed too, not just its identity.
	//
	// docs/firstboot/user.md states it to operators as a contract — "You want
	// to change the built-in roles. You cannot — they are undeletable and
	// their permissions are fixed. Create additional roles instead" — and
	// docs/firstboot/architecture.md repeats it as a deliberate non-goal. The
	// code never enforced either half.
	//
	// It matters more than the name guard: widening Auditor past read-only,
	// changes the compliance posture (FIPS 140-3 AS10.03/AS10.06/AS10.10)
	// while the record still presents as a canonical system role to anything
	// that inspects it.
	//
	// This comment used to add "nothing in the tree ever performs such an
	// update — there is no built-in permission reconcile path on boot — so
	// this refusal costs no existing caller." That stopped being true: a
	// permission rename strands every tenant seeded before it, and repairing
	// that requires writing a built-in's grants (go-qrdb#354). There is now
	// exactly ONE caller that may, ReconcileBuiltInRoles, and it does not come
	// through here — it writes the primary record directly, because its target
	// is BuiltInRoles rather than anything a caller supplies. Every other
	// caller is still refused, which is the whole point: the guard was never
	// about the write, it was about who chooses the value.
	if existing.System && req.Permissions != nil {
		return false, &SystemRoleImmutableError{ID: existing.ID, Op: "re-permissioned"}
	}
	// Its descriptive fields are the build's too: it has none.
	if existing.System && req.namesFields() {
		return false, &SystemRoleImmutableError{ID: existing.ID}
	}

	if err := validatePermissions(req.Permissions); err != nil {
		return false, err
	}
	if err := validateFields(req.Attributes, req.DisplayName, req.Description, req.Metadata); err != nil {
		return false, err
	}
	return nameChanged, nil
}

// DeleteRole removes a role by ID, after stripping it from every account
// that holds it. System roles cannot be deleted. A failure part-way leaves
// the role present and marked Deleting; calling DeleteRole again finishes it.
func (s *kvRoleStore) DeleteRole(ctx context.Context, id string) error {
	if id == "" {
		return &ValidationError{Field: "id", Reason: "must not be empty"}
	}

	// Strip the role from every holder BEFORE anything is removed, with the
	// record marked Deleting first. The mark is what lets the strip converge:
	// from the moment it lands the role can no longer be assigned
	// (ValidateAssignable) and grants nothing (ResolvePermissions), so the
	// revoker chases only assignments that were already in flight. The record
	// stays until the strip has finished because it is the retry anchor: a
	// strip that fails part-way leaves the role present and Deleting, and a
	// retry of this call resumes it. Deleting the record first would leave the
	// remaining holders with an identifier nothing could find again.
	existing, marked, err := s.markDeleting(ctx, id)
	if err != nil {
		return err
	}
	revoked, err := s.holders.RevokeRole(ctx, existing.TenantID, id)
	if err != nil {
		return &HolderRevocationError{ID: id, TenantID: existing.TenantID, Err: err}
	}

	// The record and its entries go only for the record this call marked.
	// Another delete of the same role may have finished during the strip; a
	// record written since is not this call's. Only the call that removed the
	// record frees the role's slot.
	//
	// The identity claim goes after the record, and "record absent" means that
	// every index entry is gone. So a failure before the record is removed
	// leaves it for a plain retry, and one after it leaves ONLY the claim,
	// which tenant.ReconcileDeletedIdentity then releases.
	//
	// Releasing the claim FIRST would be simpler and is wrong: between the
	// release and the record delete the id is claimable, and another tenant
	// taking it would leave this tenant's retry refused by the holder guard
	// with its record still present — listed, undeletable, unroutable by id.
	removed, err := s.removeMarked(ctx, existing, marked)
	if err != nil {
		return err
	}
	if removed && s.quota != nil {
		s.quota.Release(ctx, existing.TenantID, quota.ResourceRoles)
	}

	// Release the claim, so a stale one cannot keep routing the id to a
	// tenant that no longer holds it. If this fails the retry path completes
	// it (routingRoleService.DeleteRole).
	if err := s.forgetIdentity(ctx, id, existing.TenantID); err != nil {
		return &StoreError{Op: "delete", Detail: "identity index", Err: err}
	}

	s.emitAudit(ctx, "delete", "role:"+id, map[string]any{
		"name":            existing.Name,
		"tenantID":        existing.TenantID,
		"holders_revoked": revoked,
	})

	return nil
}

// removeMarked removes the record of r, which holds marked, and r's index
// entries. removed reports whether this call removed the record; false without
// an error means that another delete of the same mark did, and left nothing.
//
// Both entries are read first, and then the record, which must still be the
// one that was marked. With a guarded batch all three keys go in one step,
// while each of them is as it was read. A batch that a guard refused is made
// again from fresh reads, at most roleWriteAttempts times.
func (s *kvRoleStore) removeMarked(ctx context.Context, r *Role, marked []byte) (removed bool, err error) {
	pk := primaryKey(r.ID)
	batch, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	batched := ok && (s.atomicIdentity || kvstore.HasGuardedBatch(s.store))
	for attempt := 1; ; attempt++ {
		guards := []kvstore.Guard{{Key: tenantIndexKey(r.TenantID, r.ID)}, {Key: nameIndexKey(r.TenantID, r.Name)}}
		for i := range guards {
			if guards[i].Value, err = s.store.Get(ctx, guards[i].Key); err != nil {
				return false, newStoreError("delete", "index lookup after the strip", err)
			}
		}
		present, err := s.requireMarked(ctx, r, marked, attempt)
		if err != nil || !present {
			return false, err
		}
		// The key of the tenant entry holds the role's id. The name entry is
		// the role's only while its value is that id; another role's stays.
		var entries []kvstore.Guard
		for i, g := range guards {
			if g.Value != nil && (i == 0 || bytes.Equal(g.Value, []byte(r.ID))) {
				entries = append(entries, g)
			}
		}
		if !batched {
			return s.removeMarkedByKey(ctx, r, marked, entries)
		}

		writes := []kvstore.KV{{Key: pk, Delete: true}}
		for _, e := range entries {
			writes = append(writes, kvstore.KV{Key: e.Key, Delete: true})
		}
		applied, err := batch.PutAllIfAllUnchanged(ctx, append(guards, kvstore.Guard{Key: pk, Value: marked}), writes)
		switch {
		case errors.Is(err, kvstore.ErrAtomicWriteUnsupported):
			// The engine refused the batch and wrote nothing.
			return s.removeMarkedByKey(ctx, r, marked, entries)
		case err != nil:
			return s.recordRemoved(ctx, r.ID, err)
		case applied:
			return true, nil
		case attempt == roleWriteAttempts:
			return false, errDeleteOvertaken(r, attempt)
		}
		if err := s.waitToRetry(ctx, "delete"); err != nil {
			return false, err
		}
	}
}

// removeMarkedByKey is removeMarked on a store without a guarded batch. Each
// of entries is removed only while it holds the bytes that were read, and the
// record only while it holds marked. The record goes LAST, because a retry
// keys on it.
//
// One short window is left: after the record was read, another delete of the
// same mark can finish and a create can take the id and the name again. An
// entry of that new role holds the same bytes and is removed when it is
// written before this call reaches its key. The new record stays, this call
// returns tenant.ErrConcurrentUpdate, and RepairIndexes writes the entry
// again. A store without any conditional write has the same window at each
// key, the record's included, between its read and its removal.
func (s *kvRoleStore) removeMarkedByKey(ctx context.Context, r *Role, marked []byte, entries []kvstore.Guard) (bool, error) {
	remove := s.removeIfRead
	if atomicStore, ok := s.store.(kvstore.AtomicKVStore); ok {
		remove = atomicStore.CompareAndDelete
	} else if s.quota != nil {
		// Two deletes of one role could both free its slot.
		return false, &StoreError{Op: "delete", Detail: "primary", Err: ErrStoreNotAtomic}
	}
	for _, e := range entries {
		// An entry that changed is no longer this role's, and stays.
		if _, err := remove(ctx, e.Key, e.Value); err != nil {
			return false, &StoreError{Op: "delete", Detail: "index entry", Err: err}
		}
	}
	removed, err := remove(ctx, primaryKey(r.ID), marked)
	if err != nil {
		return s.recordRemoved(ctx, r.ID, err)
	}
	if removed {
		return true, nil
	}
	present, err := s.requireMarked(ctx, r, marked, 1)
	if err == nil && present {
		err = errDeleteOvertaken(r, 1)
	}
	return false, err
}

// removeIfRead removes key when a read of it returns expected. It is
// CompareAndDelete in two steps, for a store that has no conditional write.
func (s *kvRoleStore) removeIfRead(ctx context.Context, key string, expected []byte) (bool, error) {
	held, err := s.store.Get(ctx, key)
	if err != nil || held == nil || !bytes.Equal(held, expected) {
		return false, err
	}
	err = s.store.Delete(ctx, key)
	return err == nil, err
}

// requireMarked reports whether the record of r is stored, and returns an
// error when it is not the one that holds marked.
func (s *kvRoleStore) requireMarked(ctx context.Context, r *Role, marked []byte, attempts int) (present bool, err error) {
	current, err := s.store.Get(ctx, primaryKey(r.ID))
	if err != nil {
		return false, newStoreError("delete", "primary lookup after the strip", err)
	}
	if current != nil && !bytes.Equal(current, marked) {
		return true, errDeleteOvertaken(r, attempts)
	}
	return current != nil, nil
}

// recordRemoved settles a removal of the record id that failed with cause. It
// may have landed with only its answer lost: a retry would find no role and
// never free the slot. So unless cause proves that nothing was written, the
// record is read back, under a context that outlives the caller's, and the
// removal counts as made when the record is gone.
func (s *kvRoleStore) recordRemoved(ctx context.Context, id string, cause error) (bool, error) {
	if !errors.Is(cause, kvstore.ErrNotApplied) {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		actual, rerr := s.store.Get(rctx, primaryKey(id))
		if rerr == nil && actual == nil {
			return true, nil
		}
		cause = errors.Join(cause, rerr)
	}
	return false, &StoreError{Op: "delete", Detail: "primary", Err: cause}
}

// errDeleteOvertaken reports a delete of r whose record or entries changed
// after the mark.
func errDeleteOvertaken(r *Role, attempts int) error {
	return &StoreError{
		Op: "delete", Detail: "the role record changed during the delete",
		Err: &tenant.ConcurrentUpdateError{TenantID: r.TenantID, Attempts: attempts},
	}
}

// markDeleting returns the role id marked Deleting, with the bytes its record
// then holds. The mark replaces exactly the record that was read, so it never
// brings back a name that a rename has given up; a record that changed first
// is read again, at most roleWriteAttempts times.
func (s *kvRoleStore) markDeleting(ctx context.Context, id string) (*Role, []byte, error) {
	for attempt := 1; ; attempt++ {
		r, base, err := s.loadRole(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		if r.System {
			return nil, nil, &SystemRoleImmutableError{ID: id, Op: "deleted"}
		}
		if s.holders == nil {
			return nil, nil, &HolderRevokerRequiredError{ID: id}
		}
		// The record is written under the key it was read from. Its JSON
		// replaces invalid UTF-8 in an id, so the decoded id can differ.
		r.ID = id
		if r.Deleting {
			return r, base, nil
		}
		r.Deleting = true
		r.UpdatedAt = time.Now().UTC()
		marked, err := marshalRole(r)
		if err != nil {
			return nil, nil, &StoreError{Op: "delete", Detail: "marshal deleting mark", Err: err}
		}
		swap := s.recordSwap()
		if swap == nil {
			// Such a store takes no rename either.
			if err := s.store.Put(ctx, primaryKey(id), marked); err != nil {
				return nil, nil, &StoreError{Op: "delete", Detail: "mark deleting", Err: err}
			}
			return r, marked, nil
		}
		outcome, err := s.replaceRole(ctx, swap, base, r, "delete")
		if outcome == putCommitted {
			return r, marked, nil
		}
		if outcome != putLost || attempt == roleWriteAttempts {
			return nil, nil, &StoreError{Op: "delete", Detail: "mark deleting", Err: err}
		}
		if err := s.waitToRetry(ctx, "delete"); err != nil {
			return nil, nil, err
		}
	}
}

// recordSwap returns the conditional write of one key that the store offers,
// with its guarded batch where it has no single-key one, and nil when it has
// neither.
func (s *kvRoleStore) recordSwap() swapFunc {
	if atomicStore, ok := s.store.(kvstore.AtomicKVStore); ok {
		return atomicStore.CompareAndSwap
	}
	batch, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	if !ok || !s.atomicIdentity && !kvstore.HasGuardedBatch(s.store) {
		return nil
	}
	return func(ctx context.Context, key string, expected, next []byte) (bool, error) {
		return batch.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: key, Value: expected}}, []kvstore.KV{{Key: key, Value: next}})
	}
}

// ListRoles returns a paginated list of roles for the given tenant by
// scanning the tenant index prefix.
func (s *kvRoleStore) ListRoles(ctx context.Context, req *ListRolesRequest) (*ListRolesResponse, error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}

	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = tenantid.System
	}

	page := req.Page
	if page <= 0 {
		page = 1
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}

	// Collect all role IDs for the tenant via the tenant index.
	prefix := keyPrefixTenant + tenantID + "/"
	var roleIDs []string
	err := s.store.Scan(ctx, prefix, func(_ string, value []byte) error {
		roleIDs = append(roleIDs, string(value))
		return nil
	})
	if err != nil {
		return nil, &StoreError{Op: "list", Detail: "scan tenant index", Err: err}
	}

	// Sort for deterministic pagination.
	sort.Strings(roleIDs)

	total := len(roleIDs)
	start := (page - 1) * pageSize
	if start > total {
		start = total
	}
	end := start + pageSize
	if end > total {
		end = total
	}

	pageIDs := roleIDs[start:end]
	roles := make([]*Role, 0, len(pageIDs))
	for _, id := range pageIDs {
		r, err := s.GetRole(ctx, id)
		if err != nil {
			return nil, err
		}
		roles = append(roles, r)
	}

	return &ListRolesResponse{
		Roles:   roles,
		Total:   total,
		HasMore: end < total,
	}, nil
}

// ResolvePermissions returns the union of all permissions for the given
// role IDs. The result is sorted and deduplicated.
func (s *kvRoleStore) ResolvePermissions(ctx context.Context, roleIDs []string) ([]permission.Permission, error) {
	if len(roleIDs) == 0 {
		return []permission.Permission{}, nil
	}

	seen := make(map[permission.Permission]struct{})
	for _, id := range roleIDs {
		r, err := s.GetRole(ctx, id)
		if err != nil {
			return nil, err
		}
		if r.Deleting {
			// Deletion revokes the grant at once; the record only outlives
			// the mark while DeleteRole strips it from its holders.
			continue
		}
		for _, p := range r.Permissions {
			seen[p] = struct{}{}
		}
	}

	result := make([]permission.Permission, 0, len(seen))
	for p := range seen {
		result = append(result, p)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i] < result[j]
	})

	return result, nil
}

// BuiltInRoles returns the predefined system roles for the given tenant.
// Each role uses a deterministic UUID derived from its name and tenant ID.
//
// The SO, Admin, Operator, User, and Auditor permission sets are NOT
// hand-maintained lists: each is a live projection of the permission
// registry's default role-grant metadata (permission.RolePermissions),
// registered once per permission in pkg/permission/builtin_role_grants.go
// rather than duplicated here. Role placement is metadata carried by the
// permission; this function only materializes it. Because
// permission.RolePermissions reads the registry at call time rather than a
// value cached at package-init time, a permission registered by a
// higher-layer package (go-quicbaas, go-xkms) before role seeding is
// reflected here even though it was contributed after this package's own
// init() ran.
//
// Roles are ordered as follows:
//  1. SO (Security Officer) — governance only, no crypto (FIPS 140-3 AS10.03,
//     enforced structurally by permission.RegisterRoleGrant)
//  2. Admin — key lifecycle and tenant management. Grants cross-tenant
//     authority only when the role is held in the system tenant
//     (Admin@system); the system-tenant rule in pkg/auth/rbac filters
//     cross-scope permissions to system-tenant identities.
//  3. Operator — routine crypto and maintenance
//  4. User — end-user cryptographic operations
//  5. Auditor — read-only audit and state visibility
//
// Every tenant other than the system tenant also carries tenant-agent (row
// #1877), the role of a Tenant Agent principal: not a FIPS role, read and
// data grants only, assignable only within its own tenant.
//
// There is no custodian role. A key custodian is a share holder, and a share
// holder is not an RBAC principal: it authenticates with its CA-issued holder
// certificate and an enrolled factor, every holder operation is
// identity-gated, and RBAC refuses a holder identity everything (FIPS 140-3
// AS10.06).
func BuiltInRoles(tenantID string) []*Role {
	if tenantID == "" {
		tenantID = tenantid.System
	}

	now := time.Now().UTC()

	roles := []*Role{
		{
			ID:          SystemRoleID(tenantID, RoleNameSO),
			Name:        RoleNameSO,
			TenantID:    tenantID,
			Permissions: permission.RolePermissions(permission.RoleSO),
			System:      true,
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			ID:          SystemRoleID(tenantID, RoleNameAdmin),
			Name:        RoleNameAdmin,
			TenantID:    tenantID,
			Permissions: permission.RolePermissions(permission.RoleAdmin),
			System:      true,
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			ID:          SystemRoleID(tenantID, RoleNameOperator),
			Name:        RoleNameOperator,
			TenantID:    tenantID,
			Permissions: permission.RolePermissions(permission.RoleOperator),
			System:      true,
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			ID:          SystemRoleID(tenantID, RoleNameUser),
			Name:        RoleNameUser,
			TenantID:    tenantID,
			Permissions: permission.RolePermissions(permission.RoleUser),
			System:      true,
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			ID:          SystemRoleID(tenantID, RoleNameAuditor),
			Name:        RoleNameAuditor,
			TenantID:    tenantID,
			Permissions: permission.RolePermissions(permission.RoleAuditor),
			System:      true,
			CreatedAt:   now,
			UpdatedAt:   now,
		},
	}
	if !tenantid.IsSystem(tenantID) {
		roles = append(roles, tenantAgentRole(tenantID, now))
	}
	return roles
}

// tenantAgentRole is the tenant-agent built-in role record of tenantID (row
// #1877): the same shape as the five FIPS roles, with the grant set of
// permission.RoleTenantAgent. BuiltInRoles carries it in every non-system
// tenant only; the system tenant has no such role, and an assignment of its
// would-be id is refused by validateAssignable with *TenantAgentScopeError.
func tenantAgentRole(tenantID string, now time.Time) *Role {
	return &Role{
		ID:          SystemRoleID(tenantID, RoleNameTenantAgent),
		Name:        RoleNameTenantAgent,
		TenantID:    tenantID,
		Permissions: permission.RolePermissions(permission.RoleTenantAgent),
		System:      true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

// systemRoleNames is the set of role names that denote a system role.
//
// DERIVED from BuiltInRoles, OwnerRole and tenantAgentRole rather than written out a second
// time: a role added to either constructor becomes immutable without an edit
// here, so the two statements of "which roles are built in" cannot drift
// apart. A hand-maintained duplicate list is the shape that produced this
// defect in the first place.
//
// Built lazily rather than in a package initializer. BuiltInRoles resolves its
// permissions through the global permission registry, and an initializer would
// bind this set to whatever that registry happened to hold at package-init
// time — an ordering dependency this predicate does not need, since it reads
// only the names.
var systemRoleNames = sync.OnceValue(func() map[string]struct{} {
	builtIn := BuiltInRoles(tenantid.System)
	names := make(map[string]struct{}, len(builtIn)+1)
	for _, r := range builtIn {
		names[r.Name] = struct{}{}
	}
	names[OwnerRole(tenantid.System).Name] = struct{}{}
	// tenant-agent is not seeded in the system tenant, but its name is
	// reserved there too: no caller creates a custom role of that name in
	// any tenant (canonicalSystemRole finds none in the system tenant, so
	// requireCanonicalSystemRole refuses the create).
	names[tenantAgentRole(tenantid.System, time.Time{}).Name] = struct{}{}
	return names
})

// IsSystemRoleName reports whether name denotes a system role — one of the five
// canonical FIPS 140-3 / PCI-DSS roles or Owner.
//
// This is the sole authority for the Role.System flag: CreateRole DERIVES the
// flag from the name it is given and CreateRoleRequest carries no System field
// at all. That is deliberate and is the security property, not an omission. An
// API-settable System flag would let any caller holding roles:create mint a
// role nothing can ever delete — a privilege-escalation surface offered in
// exchange for nothing, since the only roles that need the flag are the ones
// this package constructs itself.
//
// Immutability is keyed on the NAME, in every tenant, and deliberately NOT on
// the identifier. Two reasons:
//
//   - A cluster seeded before the move off UUIDv5 holds its system roles under
//     legacy identifiers (see SystemRoleID). Keying on the identifier would
//     leave exactly those roles mutable — the oldest deployments, the ones
//     with the most to lose.
//   - Role names are unique within a tenant, so "the role named admin in
//     tenant T" is a stable designation while an identifier is not.
//
// The consequence is that the canonical names are RESERVED in every tenant: a
// caller who creates a role named "admin" gets an immutable one, holding
// whatever permissions they asked for. That is the intended reading — the
// names carry meaning to the RBAC authorizer, which resolves the SO deny-list
// and the strict-separation-of-duties Owner strip through them.
func IsSystemRoleName(name string) bool {
	_, ok := systemRoleNames()[name]
	return ok
}

// canonicalSystemRole returns the role a system name MUST denote in the given
// tenant — the constructor-defined record, with its deterministic id and its
// fixed permission set — or nil when the name is not a system role name.
func canonicalSystemRole(tenantID, name string) *Role {
	for _, r := range BuiltInRoles(tenantID) {
		if r.Name == name {
			return r
		}
	}
	if owner := OwnerRole(tenantID); owner.Name == name {
		return owner
	}
	return nil
}

// requireCanonicalSystemRole refuses any create under a reserved name that is
// not the canonical role that name denotes.
//
// Deriving System from the name alone is not enough on its own. A caller
// holding roles:create could otherwise persist a role named "so" with a random
// id and one unrelated permission, and the derivation would make that record
// UNDELETABLE — squatting the unique name that bootstrap needs and that the
// RBAC authorizer resolves through, with no way to remove it. The immutability
// added for go-qrdb#17 would have handed an attacker a better weapon than the
// mutable roles it fixed, which is the blast-radius trap: a fix that opens a
// worse failure mode than the defect.
//
// Both halves of the identity are checked because docs/firstboot/architecture.md
// makes both normative: each built-in "gets a fixed UUIDv8 (SHA-256) derived
// from its name, so role identity is stable across clusters", and "the
// built-in roles are fixed". Requiring the id alone would still admit a
// canonical-id role carrying arbitrary grants.
//
// Nothing is lost by being strict: both seeding paths — pkg/bootstrap's
// seedTenantRoles and pkg/firstboot — already pass exactly the constructor's
// id and permissions, so the only create this refuses is one that would have
// produced a malformed built-in. A caller who reconstructs the canonical role
// exactly is admitted, because that create is indistinguishable from seeding.
func requireCanonicalSystemRole(tenantID string, req *CreateRoleRequest) error {
	canonical := canonicalSystemRole(tenantID, req.Name)
	if canonical == nil {
		// Unreachable while systemRoleNames is derived from the same two
		// constructors; refuse rather than fall through to a permissive path
		// if that ever stops being true.
		return &ReservedRoleNameError{
			Name:     req.Name,
			TenantID: tenantID,
			Detail:   "reserved name denotes no canonical role",
		}
	}
	if req.ID != canonical.ID {
		return &ReservedRoleNameError{
			Name:     req.Name,
			TenantID: tenantID,
			Detail:   "a system role must be created with its canonical deterministic id",
		}
	}
	if !permissionSetsEqual(req.Permissions, canonical.Permissions) {
		return &ReservedRoleNameError{
			Name:     req.Name,
			TenantID: tenantID,
			Detail:   "a system role must be created with exactly its canonical permission set",
		}
	}
	return nil
}

// permissionSetsEqual compares two permission lists as SETS: order carries no
// meaning in a grant, and a repeated permission grants nothing extra.
func permissionSetsEqual(a, b []permission.Permission) bool {
	as := make(map[permission.Permission]struct{}, len(a))
	for _, p := range a {
		as[p] = struct{}{}
	}
	bs := make(map[permission.Permission]struct{}, len(b))
	for _, p := range b {
		bs[p] = struct{}{}
	}
	if len(as) != len(bs) {
		return false
	}
	for p := range as {
		if _, ok := bs[p]; !ok {
			return false
		}
	}
	return true
}

// OwnerRole returns the standard-posture Owner role for the given tenant.
// Owner holds the full operational permission set (permission.All()) and is
// the convenience superuser used when separation of duties is NOT enforced.
//
// It is deliberately NOT part of BuiltInRoles: it is seeded and assigned to
// the bootstrap admin only under the standard (non-strict) posture by
// pkg/firstboot, and the RBAC authorizer voids any Owner grant when strict
// separation of duties is active (FIPS 140-3 mode or
// auth.separation_of_duties=true). An empty tenantID defaults to
// SystemTenantID to match BuiltInRoles behavior.
func OwnerRole(tenantID string) *Role {
	if tenantID == "" {
		tenantID = tenantid.System
	}
	now := time.Now().UTC()
	return &Role{
		ID:          SystemRoleID(tenantID, RoleNameOwner),
		Name:        RoleNameOwner,
		TenantID:    tenantID,
		Permissions: ownerPermissions(),
		System:      true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

// ownerPermissions returns the permission set for the Owner role: every
// registered permission. This breadth is acceptable ONLY because the Owner
// role is confined to the standard (non-compliance) RBAC posture — see
// OwnerRole and RoleNameOwner.
func ownerPermissions() []permission.Permission {
	return permission.All()
}

// SystemRoleID returns the canonical deterministic UUID for any named
// system role in the given tenant. It is used by the RBAC authorizer for
// fast identity checks (e.g., the SO deny-list match by deterministic role
// ID) and by the bootstrap flow to grant the canonical Admin@system role
// with a stable cluster-wide identifier. An empty tenantID defaults to
// SystemTenantID to match BuiltInRoles behavior.
func SystemRoleID(tenantID, roleName string) string {
	if tenantID == "" {
		tenantID = tenantid.System
	}
	return deterministicUUID(tenantID, roleName)
}

// SystemRoleIDs returns every system role's canonical ID in the given
// tenant, keyed by role name: the built-in roles and the owner role, each
// mapped to SystemRoleID(tenantID, name). Each role has exactly one canonical
// (UUIDv8) ID; this is not the removed UUIDv5/v8 dual-read set. An empty
// tenantID defaults to the system tenant, as in SystemRoleID. The map is
// freshly allocated on every call, so a caller may modify it freely.
func SystemRoleIDs(tenantID string) map[string]string {
	names := systemRoleNames()
	ids := make(map[string]string, len(names))
	for name := range names {
		ids[name] = SystemRoleID(tenantID, name)
	}
	return ids
}

// systemRoleNamespace domain-separates role identifiers from every other
// SHA-256 derivation in the system. UUIDv8 leaves the derivation entirely
// to the application (RFC 9562 §5.8), so unlike a v3/v5 namespace this is
// hashed as a literal prefix rather than as sixteen namespace bytes.
const systemRoleNamespace = "go-qrdb:role-namespace/v8/"

// deterministicUUID derives the stable identifier of a named role in a
// tenant as an RFC 9562 §5.8 UUIDv8 over SHA-256. UUIDv8 is the version
// reserved for custom, application-defined derivations, which is what a
// name-based UUID over an approved hash is: sections 5.3 and 5.5 fix v3 to
// MD5 and v5 to SHA-1, neither of which exists under FIPS 140-3, so no
// versioned name-based UUID can carry a SHA-256 derivation.
//
// The result keeps the 36-character UUID text shape, so no caller, index
// key, or wire format reformats.
//
// tenantID and name are length-prefixed rather than merely joined so that
// the encoding is injective: without framing, tenant "a/b" with role "c"
// and tenant "a" with role "b/c" would hash identically and two distinct
// roles would collide on one identifier.
func deterministicUUID(tenantID, name string) string {
	buf := make([]byte, 0, len(systemRoleNamespace)+len(tenantID)+len(name)+16)
	buf = append(buf, systemRoleNamespace...)
	buf = strconv.AppendInt(buf, int64(len(tenantID)), 10)
	buf = append(buf, ':')
	buf = append(buf, tenantID...)
	buf = strconv.AppendInt(buf, int64(len(name)), 10)
	buf = append(buf, ':')
	buf = append(buf, name...)

	sum := sha256.Sum256(buf)

	var u uuid.UUID
	copy(u[:], sum[:len(u)])
	u[6] = (u[6] & 0x0f) | 0x80 // version 8
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 9562 variant (10xx)
	return u.String()
}

// isBuiltInRoleIDSpace reports whether id lies in the space deterministicUUID
// draws from: a version 8 UUID of the RFC 9562 variant. Generated role ids are
// version 4, so only a caller-supplied id can land here.
func isBuiltInRoleIDSpace(id string) bool {
	if id == "" {
		return false
	}
	u, err := uuid.Parse(id)
	return err == nil && u.Version() == 8 && u.Variant() == uuid.RFC4122
}

// validatePermissions checks that every permission in the slice is either
// registered in the global permission registry or a whole-segment wildcard
// (e.g. "keys:*"). Wildcards are admitted because the RBAC authorizer expands
// them against concrete resource:action checks at authorization time.
func validatePermissions(perms []permission.Permission) error {
	for _, p := range perms {
		if permission.IsWildcard(p) {
			continue
		}
		if !permission.IsRegistered(p) {
			return &InvalidPermissionError{Permission: string(p)}
		}
	}
	return nil
}

// marshalRole serializes a role for storage.
//
// It clears RetiredPermissions first, and it is the ONLY path that writes a
// role record, so that field cannot reach the store. That matters because
// GetRole populates it on read and UpdateRole writes back the very value
// GetRole returned: a plain json.Marshal at either call site would persist a
// snapshot of one build's registry into the record, and the next build would
// then read stale drift back out as if it were stored grant data.
func marshalRole(r *Role) ([]byte, error) {
	stored := *r
	stored.RetiredPermissions = nil
	return json.Marshal(&stored)
}

// primaryKey builds the primary record key for a role ID.
func primaryKey(id string) string {
	return keyPrefixPrimary + id
}

// tenantIndexKey builds the tenant index key for a role within a tenant.
func tenantIndexKey(tenantID, roleID string) string {
	return keyPrefixTenant + tenantID + "/" + roleID
}

// nameIndexKey builds the role name secondary index key.
func nameIndexKey(tenantID, name string) string {
	return keyPrefixName + tenantID + "/" + name
}
