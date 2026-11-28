package tenant

import (
	"context"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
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
	AuditTenantDeleted(ctx context.Context, tenantID string, removed IdentityRelease)
}

// IdentityTeardownWiring is implemented by both tenant services: the
// composition root hands DeleteTenant its identity releaser and auditor
// once the identity index and audit sink exist.
type IdentityTeardownWiring interface {
	SetIdentityReleaser(IdentityReleaser)
	SetTeardownAuditor(TeardownAuditor)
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

func (t *teardownSeams) auditDeleted(ctx context.Context, tenantID string, removed IdentityRelease) {
	if t.deleteAuditor != nil {
		t.deleteAuditor.AuditTenantDeleted(ctx, tenantID, removed)
	}
}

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

func (a *auditTeardown) AuditTenantDeleted(ctx context.Context, tenantID string, removed IdentityRelease) {
	audit.EmitBestEffort(ctx, a.sink, "tenant", audit.AuditEvent{
		TenantID: tenantID,
		Resource: "tenant:" + tenantID,
		Action:   AuditActionTenantDeleted,
		Outcome:  audit.OutcomeSuccess,
		Attributes: map[string]any{
			"tenant_id":      tenantID,
			"users_removed":  removed.Users,
			"roles_removed":  removed.Roles,
			"groups_removed": removed.Groups,
		},
	})
}
