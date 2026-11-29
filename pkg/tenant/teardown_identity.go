package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// AuditActionTenantDeleted is the audit action of a completed DeleteTenant.
// Its attributes name the identities the teardown removed: users_removed,
// roles_removed and groups_removed (go-qrdb#1783).
const AuditActionTenantDeleted = "tenant_deleted"

// IdentityRelease counts the identity-index claims one teardown pass
// released, per kind. A re-issued delete counts only what the earlier,
// failed pass left behind.
type IdentityRelease struct {
	Users  int
	Roles  int
	Groups int
}

func (r *IdentityRelease) add(kind IdentityKind) {
	switch kind {
	case IdentityUser:
		r.Users++
	case IdentityRole:
		r.Roles++
	case IdentityGroup:
		r.Groups++
	}
}

// IdentityReleaser removes every identity-index claim a tenant holds.
//
// The identity index lives in the SYSTEM tenant's namespace
// ("system/__sys:identity_idx/tenant/{kind}/{id}"), so the keyspace reclaim
// of the deleted tenant's own prefix never reaches it. Left in place, a
// claim keeps routing a by-id read of the deleted tenant's user or role to
// a tenant that no longer exists. DeleteTenant releases them itself, so a
// caller never pre-cleans a tenant's users or roles (go-qrdb#1783).
type IdentityReleaser interface {
	ReleaseTenantIdentities(ctx context.Context, tenantID string) (IdentityRelease, error)
}

// TeardownAuditor records a completed tenant teardown. It is called once,
// after the teardown committed, with what the teardown removed.
type TeardownAuditor interface {
	AuditTenantDeleted(ctx context.Context, deletion TenantDeletion) error
}

// TenantDeletion is one completed delete, as its tenant_deleted event
// records it: the deleted tenant, the caller that issued the delete, and
// the tenant's users and roles counted before anything was destroyed.
type TenantDeletion struct {
	TenantID    string
	Actor       string
	ActorTenant string
	Users       int
	Roles       int
}

// IdentityCounter counts the users and roles a tenant holds in its own
// store. DeleteTenant counts them before the fence, while an isolated
// tenant's home store still exists, and pins the counts on the tombstone.
type IdentityCounter interface {
	CountTenantIdentities(ctx context.Context, tenantID string) (IdentityRelease, error)
}

// UserRecordPrefix and RoleRecordPrefix are the primary-record key prefixes
// of a user and a role in a tenant's resolved store. pkg/user and pkg/role
// key their records with these, so the delete's count and the stores cannot
// drift apart.
const (
	UserRecordPrefix = "__sys:users/id/"
	RoleRecordPrefix = "__sys:roles/id/"
)

// resolvedIdentityCounter counts a tenant's user and role records in the
// store a StoreResolver gives its IAM data: the confined "{tenant}/" view
// for a prefix tenant, the home store for an isolated one.
type resolvedIdentityCounter struct {
	resolver StoreResolver
}

// NewIdentityCounter returns the IdentityCounter over resolver.
func NewIdentityCounter(resolver StoreResolver) (IdentityCounter, error) {
	if resolver == nil {
		return nil, ErrNilIdentityIndexResolver
	}
	return &resolvedIdentityCounter{resolver: resolver}, nil
}

// CountTenantIdentities implements IdentityCounter.
func (c *resolvedIdentityCounter) CountTenantIdentities(ctx context.Context, tenantID string) (IdentityRelease, error) {
	var n IdentityRelease
	store, err := c.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return n, &IdentityIndexError{Op: "count", Err: err}
	}
	for _, p := range []struct {
		prefix string
		count  *int
	}{{UserRecordPrefix, &n.Users}, {RoleRecordPrefix, &n.Roles}} {
		if err := store.Scan(ctx, p.prefix, func(string, []byte) error {
			*p.count++
			return nil
		}); err != nil {
			return IdentityRelease{}, &IdentityIndexError{Op: "count", Err: err}
		}
	}
	return n, nil
}

// IdentityTeardownWiring is implemented by both tenant services: the
// composition root hands DeleteTenant its identity releaser and auditor
// once the identity index and audit sink exist.
type IdentityTeardownWiring interface {
	SetIdentityReleaser(IdentityReleaser)
	SetTeardownAuditor(TeardownAuditor)
	SetIdentityCounter(IdentityCounter)
}

// IdentityReleaseError is a failed identity-claim release. It is always
// wrapped in a *TeardownError: the tenant id stays retired, and re-issuing
// the delete completes the release.
type IdentityReleaseError struct {
	TenantID string
	Err      error
}

func (e *IdentityReleaseError) Error() string {
	return "tenant " + e.TenantID + ": release identities: " + e.Err.Error()
}

func (e *IdentityReleaseError) Unwrap() error { return e.Err }

// SetIdentityReleaser wires the identity releaser DeleteTenant runs after
// the keyspace reclaim.
func (t *teardownSeams) SetIdentityReleaser(r IdentityReleaser) { t.identities = r }

// SetTeardownAuditor wires the auditor of a completed DeleteTenant.
func (t *teardownSeams) SetTeardownAuditor(a TeardownAuditor) { t.deleteAuditor = a }

// SetIdentityCounter wires the counter DeleteTenant runs before the fence.
func (t *teardownSeams) SetIdentityCounter(c IdentityCounter) { t.counter = c }

// stampDeletion sets the durable deletion record on a retired tombstone:
// the issuing actor, from ctx as pkg/role's audit takes it, and the
// tenant's users and roles counted now, before the fence and before any
// home store is destroyed. An undone create's tombstone gets none, so an
// undone create is never audited as tenant_deleted. A failed count is
// returned before anything is written or destroyed.
func (t *teardownSeams) stampDeletion(ctx context.Context, tenantID string, ts *Tombstone) (*Tombstone, error) {
	if ts == nil || ts.Undone() {
		return ts, nil
	}
	rec := &DeletionRecord{}
	if id := auth.IdentityFromContext(ctx); id != nil {
		rec.Actor = id.Subject
		rec.ActorTenant = id.TenantID
	}
	if t.counter != nil {
		n, err := t.counter.CountTenantIdentities(ctx, tenantID)
		if err != nil {
			return nil, &IdentityReleaseError{TenantID: tenantID, Err: err}
		}
		rec.Users, rec.Roles = n.Users, n.Roles
	}
	ts.Deletion = rec
	return ts, nil
}

func (t *teardownSeams) releaseIdentities(ctx context.Context, tenantID string) (IdentityRelease, error) {
	if t.identities == nil {
		return IdentityRelease{}, nil
	}
	removed, err := t.identities.ReleaseTenantIdentities(ctx, tenantID)
	if err != nil {
		return removed, &IdentityReleaseError{TenantID: tenantID, Err: err}
	}
	return removed, nil
}

func (t *teardownSeams) auditDeleted(ctx context.Context, store undoStore, tenantID string) error {
	if t.deleteAuditor == nil {
		return nil
	}
	ts, _, err := readDeletion(ctx, store, tenantID)
	if err != nil || ts == nil {
		return err
	}
	rec := ts.Deletion
	// Emit, then mark: a crash between the two re-emits the same event,
	// with the same actor and counts, on the re-issued delete; marking
	// first would lose it.
	if err := t.deleteAuditor.AuditTenantDeleted(ctx, TenantDeletion{
		TenantID:    tenantID,
		Actor:       rec.Actor,
		ActorTenant: rec.ActorTenant,
		Users:       rec.Users,
		Roles:       rec.Roles,
	}); err != nil {
		return &TenantDeletedAuditError{TenantID: tenantID, Err: err}
	}
	return markAudited(ctx, store, tenantID)
}

// readDeletion returns the tenant's retired tombstone and its raw bytes
// when it carries a deletion record not yet audited, else nil.
func readDeletion(ctx context.Context, store undoStore, tenantID string) (*Tombstone, []byte, error) {
	data, err := store.Get(ctx, tombstoneKey(tenantID))
	if err != nil && !isAbsent(err) {
		return nil, nil, &StoreError{Op: "tombstone-get", Err: err}
	}
	if err != nil || data == nil {
		return nil, nil, nil
	}
	var ts Tombstone
	if json.Unmarshal(data, &ts) != nil || ts.Undone() || ts.Deletion == nil || ts.Deletion.Audited {
		return nil, nil, nil
	}
	return &ts, data, nil
}

// markAudited sets the deletion record's Audited flag, so no later pass
// emits the event again. A lost swap re-reads and retries the mark only.
func markAudited(ctx context.Context, store undoStore, tenantID string) error {
	key := tombstoneKey(tenantID)
	for attempt := 0; attempt < maxTeardownFenceAttempts; attempt++ {
		ts, data, err := readDeletion(ctx, store, tenantID)
		if err != nil || ts == nil {
			return err
		}
		ts.Deletion.Audited = true
		next, err := json.Marshal(ts)
		if err != nil {
			return &StoreError{Op: "marshal-tombstone", Err: err}
		}
		cas, ok := store.(compareAndSwapper)
		if !ok {
			// A retired tombstone is written with a plain put (see
			// putTombstone); a store without a guarded swap is marked
			// the same way.
			if err := store.Put(ctx, key, next); err != nil {
				return &StoreError{Op: "tombstone-audited", Err: err}
			}
			return nil
		}
		swapped, err := cas.CompareAndSwap(ctx, key, data, next)
		if err != nil {
			return &StoreError{Op: "tombstone-audited", Err: err}
		}
		if swapped {
			return nil
		}
	}
	return &StoreError{Op: "tombstone-audited", Err: errTombstoneContended}
}

// errTombstoneContended is a deletion record whose mark lost every swap.
var errTombstoneContended = errors.New("tenant: tombstone rewritten during every attempt to mark it audited")

// TenantDeletedAuditError is a tenant_deleted event the audit sink did not
// take. It is wrapped in a *TeardownError: the deletion record is not
// marked, so re-issuing the delete emits it.
type TenantDeletedAuditError struct {
	TenantID string
	Err      error
}

func (e *TenantDeletedAuditError) Error() string {
	return "tenant: audit tenant_deleted for " + e.TenantID + ": " + e.Err.Error()
}

func (e *TenantDeletedAuditError) Unwrap() error { return e.Err }

// ReleaseTenantIdentities deletes every claim the tenant holds, of every
// kind. Each delete is guarded on the token it read, so a claim another
// tenant took on the id in the meantime is left alone. Claims already gone
// are not an error, so a re-issued delete finishes what a failed pass left.
func (i *kvIdentityIndex) ReleaseTenantIdentities(ctx context.Context, tenantID string) (IdentityRelease, error) {
	var removed IdentityRelease
	if tenantID == "" || tenantid.IsSystem(tenantID) {
		return removed, nil
	}
	store, err := i.store(ctx)
	if err != nil {
		return removed, &IdentityIndexError{Op: "release", Err: err}
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return removed, &IdentityIndexError{Op: "release", Err: ErrIdentityStoreNotAtomic}
	}
	normalized := tenantid.Normalize(tenantID)
	for _, kind := range []IdentityKind{IdentityUser, IdentityRole, IdentityGroup} {
		prefix := identityIndexKeyPrefix + string(kind) + "/"
		owned := map[string]string{}
		if err := store.Scan(ctx, prefix, func(key string, value []byte) error {
			holder := tenantFromClaimToken(string(value))
			if holder == tenantID || holder == normalized {
				owned[key] = string(value)
			}
			return nil
		}); err != nil {
			return removed, &IdentityIndexError{Op: "release", Kind: kind, Err: err}
		}
		for key, token := range owned {
			deleted, err := atomicStore.CompareAndDelete(ctx, key, []byte(token))
			if err != nil {
				return removed, &IdentityIndexError{Op: "release", Kind: kind, ID: strings.TrimPrefix(key, prefix), Err: err}
			}
			if deleted {
				removed.add(kind)
			}
		}
	}
	return removed, nil
}

// auditTeardown is the TeardownAuditor over an audit sink.
type auditTeardown struct {
	sink audit.AuditLogger
}

// NewTeardownAuditor returns a TeardownAuditor that emits one
// AuditActionTenantDeleted event per completed delete to sink. A nil sink
// returns nil, which DeleteTenant treats as no auditor.
func NewTeardownAuditor(sink audit.AuditLogger) TeardownAuditor {
	if sink == nil {
		return nil
	}
	return &auditTeardown{sink: sink}
}

func (a *auditTeardown) AuditTenantDeleted(ctx context.Context, d TenantDeletion) error {
	// The platform (system tenant) trail: the deleted tenant's own record
	// is gone by now, so an entitlement lookup keyed on it would fall back
	// to the defaults and a tenant entitled to a replicated trail would
	// lose the event. The deleted tenant is the Resource and an attribute.
	return a.sink.Emit(ctx, audit.AuditEvent{
		Actor:    d.Actor,
		TenantID: tenantid.System,
		Resource: "tenant:" + d.TenantID,
		Action:   AuditActionTenantDeleted,
		Outcome:  audit.OutcomeSuccess,
		Attributes: map[string]any{
			"tenant_id":     d.TenantID,
			"actor_tenant":  d.ActorTenant,
			"users_removed": d.Users,
			"roles_removed": d.Roles,
		},
	})
}
