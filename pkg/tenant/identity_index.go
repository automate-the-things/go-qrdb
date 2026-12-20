// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/identityidx"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// IdentityID renders a numeric identity id as the index's key segment.
//
// Numeric ids are decimal here rather than the fixed-width big-endian
// encoding the user store's own keys use: the index is never scanned in id
// order, and the CLI and every transport name a user by its decimal id.
//
// It is exported for the same reason IdentityNamespace is. More than one
// package composes an index key for a user id — pkg/user's store and router
// write and read entries, and the auth-factor migration in pkg/service reads
// them to establish which tenant owns a legacy record — and a reader that
// rendered the id differently from the writer would find nothing and report
// it as "no claim", which is indistinguishable from an id that genuinely has
// none. One formula, called by both sides.
func IdentityID(id uint64) string {
	return strconv.FormatUint(id, 10)
}

// IdentityKind names the family of identity record an index entry
// describes. The kind is the first key segment, so the families occupy
// disjoint keyspaces and a user id can never resolve a role's entry.
type IdentityKind string

const (
	// IdentityUser is the kind for pkg/user records.
	IdentityUser IdentityKind = "user"

	// IdentityRole is the kind for pkg/role records.
	IdentityRole IdentityKind = "role"

	// IdentityGroup is the kind for pkg/group records.
	IdentityGroup IdentityKind = "group"
)

// identityIndexKeyPrefix is the reserved keyspace the index occupies WITHIN the
// system tenant's identity namespace. The physical key is therefore
// "system/__sys:identity_idx/tenant/{kind}/{id}" — IdentityNamespace supplies
// the leading segment, never a hand-rolled string here.
//
// Deliberately NOT "__sys:placement/": that prefix already belongs to
// pkg/placement, which records where a dedicated database's Raft shard lives.
// Two unrelated indexes under one prefix would be a collision waiting for the
// day one of them is scanned by prefix.
const identityIndexKeyPrefix = identityIndexKeyspace + "tenant/"

// ErrNilIdentityIndexStore is returned when an identity index is constructed
// over a nil store.
var ErrNilIdentityIndexStore = errors.New("tenant: nil identity index store")

// ErrNilIdentityIndexResolver is returned when an identity index is
// constructed over a nil StoreResolver.
var ErrNilIdentityIndexResolver = errors.New("tenant: nil identity index store resolver")

// ErrEmptyIdentityID is returned when an index operation names an empty id.
// An empty id would key every record in the family to one entry.
var ErrEmptyIdentityID = errors.New("tenant: empty identity id")

// ErrEmptyClaimToken is returned when a release names no claim. Releasing
// without a token would be an unguarded delete.
var ErrEmptyClaimToken = errors.New("tenant: empty claim token")

// ErrIdentityStoreNotAtomic is returned when a claim is attempted against a
// store with no compare-and-set.
//
// A claim that reads and then writes is two operations with a window between
// them, and two proposers racing through that window both observe "absent"
// and both win — which is the capture this index exists to refuse. There is
// no honest degraded mode: a non-atomic claim is a claim in name only, so
// this refuses instead. Every state machine implements the conditional write
// the claim needs (PebbleStateMachine, MVCCEngine and KVEngine, the last as
// of #41), so a store reaching this is a wiring mistake, not a deployment.
var ErrIdentityStoreNotAtomic = errors.New("tenant: identity index store cannot claim atomically")

// ErrIdentityIndexNoHomeLocator is returned by Record and PrepareClaim of an
// index built by NewResolvedIdentityIndex over a resolver that is not a
// HomeLocator, for a deletable tenant. Such an index cannot tell a tenant
// homed in the shared store from one routed to a store of its own, so it
// cannot write the per-tenant entry the tenant's teardown removes a claim by:
// an entry naming a tenant whose records live elsewhere would put that tenant
// into the shared store, and a claim without its entry would outlive the
// tenant (go-qrdb#1787). Lookups need no home, so the index is still built and
// serves them; only the writes that take an entry are refused. The system
// tenant takes no entry and is not refused. The resolver NewStoreResolver
// returns is a HomeLocator.
var ErrIdentityIndexNoHomeLocator = errors.New("tenant: identity index resolver is not a HomeLocator")

// IdentityIndex maps a globally unique identity id to the tenant whose
// store physically holds that record.
//
// It exists because identity ids are global while identity STORAGE is not.
// A Snowflake user id and a UUID role id are unique across the whole
// deployment, and every transport exposes operations that name a record by
// id alone — `users delete <id>`, `roles assign --role <id>`. Before tenant
// keyspaces were confined (#41) those operations worked by accident: every
// prefix tenant shared one keyspace, so "the caller's tenant" and "the
// tenant that holds the record" were the same store. Confining the keyspaces
// made that accident stop working, which is what this index replaces — a
// deliberate lookup instead of a coincidence.
//
// SCOPE. An entry carries the id and the tenant, and nothing else. It lives
// in the system tenant's identity namespace, which means it necessarily
// sits OUTSIDE a barrier tenant's encryption: a caller who can read the
// system store learns that an id exists and which tenant holds it. It must
// therefore never carry a username, a role name, permissions, or any other
// attribute of the record — those stay inside the tenant's store, behind
// the tenant's barrier. Resolution is only ever a routing decision; the
// authorization decision stays with EffectiveTenant and the record's own
// store, and a sealed barrier still refuses (see OwningTenant).
type IdentityIndex interface {
	// Record CLAIMS an id for a tenant and returns the claim's TOKEN. It
	// succeeds ONLY when this call creates the claim: every pre-existing
	// claim is refused with *IdentityClaimConflictError and changes nothing,
	// including one this same tenant already holds.
	//
	// Refusing the holder's own re-claim is a requirement, not an oversight.
	// A create that proceeds on a claim it did not win can have that claim
	// released out from under it by a concurrent same-tenant delete, leaving
	// a record with no entry that no by-id operation can reach. A caller
	// retrying a failed create releases its claim first rather than
	// re-recording over it.
	//
	// The returned token identifies THIS claim, not merely its tenant. Two
	// claims made by the same tenant for the same id at different times have
	// different tokens, which is what lets Forget tell one generation from
	// the next. Callers pass it back verbatim; it is opaque.
	//
	// An EMPTY token with a nil error means no claim was taken, because the
	// tenant keeps no entry in this index (an isolated tenant, whose records
	// live in its home store). There is nothing to release.
	Record(ctx context.Context, kind IdentityKind, id, tenantID string) (token string, err error)

	// Forget releases the claim identified by token, and only that claim.
	//
	// A token that no longer matches what is stored means the claim it named
	// is gone — released already, or released and RE-CREATED by a newer one.
	// That returns *IdentityClaimStaleError and changes nothing: a releaser
	// holding a stale token must never delete the claim that replaced it.
	// Releasing an id with no claim at all is not an error.
	//
	// Matching on the tenant alone would not be enough. Two concurrent
	// releases for one tenant both read the claim, the first succeeds, a
	// concurrent create re-uses the id and writes a NEW claim whose tenant is
	// the same, and the second, stale release matches it and deletes it —
	// leaving a live record unroutable by id.
	Forget(ctx context.Context, kind IdentityKind, id, token string) error

	// Lookup returns the claim on an id, and false when it has none.
	Lookup(ctx context.Context, kind IdentityKind, id string) (Claim, bool, error)

	// PrepareClaim returns the writes Record would itself perform for a FRESH
	// claim on id in tenantID — the claim key and a newly minted token, first,
	// then, for every tenant but the system tenant, the claim's per-tenant
	// entry holding the same token (go-qrdb#1787) — WITHOUT
	// performing it and without touching any store. It exists so a caller
	// that also writes its own record can fold both into ONE atomic
	// operation instead of Record's own check-then-write:
	//
	//	claim, token, err := index.PrepareClaim(kind, id, tenantID)
	//	if err != nil {
	//		return err
	//	}
	//	// A deletable tenant's claim is fenced against its teardown
	//	// (go-qrdb#1786): a tombstoned tenant is refused here with
	//	// *TenantDeletedError, and a teardown that runs after this read
	//	// refuses the batch below.
	//	fence, err := tenant.ClaimFenceGuards(ctx, index, tenantID)
	//	if err != nil {
	//		return err
	//	}
	//	guards := append([]kvstore.Guard{{Key: claim[0].Key}}, ownGuards...)
	//	guards = append(guards, fence...)
	//	applied, err := guarded.PutAllIfAllUnchanged(ctx, guards,
	//		append(claim, ownWrites...))
	//	if err != nil {
	//		return err // outcome unknown unless errors.Is(err, kvstore.ErrNotApplied)
	//	}
	//	if !applied {
	//		// Refused: nothing was written. Tell a retiring tenant from a
	//		// held claim or a held guard of the caller's own.
	//		moved, err := tenant.ClaimFenceMoved(ctx, store, fence)
	//		if err != nil {
	//			return err
	//		}
	//		if moved {
	//			return tenant.ErrIdentityTenantRetiring
	//		}
	//		return errIDTaken // the claim key or one of ownGuards is held
	//	}
	//
	// closing the exact window Record's own doc warns about: "a create which
	// dies after claiming leaves the id claimed with no record behind it."
	// That window cannot open here, because the claim key and the caller's
	// own keys commit in the SAME proposal — either all of them land, or
	// none do (go-qrdb#555).
	//
	// PrepareClaim performs NO uniqueness check itself: it is pure key and
	// token synthesis, so two concurrent callers can each prepare a claim
	// for the same id, and only the GUARD in each one's own
	// PutAllIfAllUnchanged call decides which — if either — actually commits.
	// The caller is entirely responsible for guarding on this write's key
	// being absent.
	//
	// It is meaningful ONLY when the caller's batch targets the EXACT store
	// this index would itself resolve to. That holds for an index built with
	// NewIdentityIndex, whose store is fixed at construction — which is
	// exactly the shape a boot-time composer confined to the system
	// identity namespace has. It does NOT hold for NewResolvedIdentityIndex,
	// which resolves the system tenant's store fresh on every call and may
	// legitimately differ from a per-tenant caller's own store (a
	// barrier-isolated tenant's, for one) — folding a claim prepared there
	// into a DIFFERENT store's batch would silently write it to the wrong
	// place. Nothing in this method can detect that misuse; it is the
	// caller's obligation, exactly as WithIdentityIndex's own doc already
	// requires ("one function writes the record and its entry, so the two
	// cannot disagree").
	//
	// It resolves no placement either. Record claims nothing for a tenant
	// whose records live in its home store, and PrepareClaim cannot ask the
	// HomeLocator, so on an index that locates homes (NewResolvedIdentityIndex
	// over a HomeLocator) it refuses every tenant but the system tenant.
	PrepareClaim(kind IdentityKind, id, tenantID string) ([]kvstore.KV, string, error)
}

// Claim is a recorded identity claim: which tenant holds the id, and the
// token identifying this particular claim of it.
//
// Tenant is what routing needs; Token is what releasing needs. They are
// separate fields because a release guarded on the tenant alone cannot tell
// one generation of a claim from the next.
type Claim struct {
	// Tenant holds the id.
	Tenant string
	// Token identifies this claim. Opaque to callers.
	Token string
}

// IdentityClaimConflictError is returned when an id is already claimed by a
// DIFFERENT tenant.
//
// The claim is what makes the index a routing authority rather than a
// last-writer-wins map. Role ids are CALLER-SUPPLIED — CreateRoleRequest.ID
// travels from the REST and gRPC surfaces straight into the store — so
// without a claim a tenant could create a role carrying another tenant's role
// id, overwrite that id's entry, and silently redirect every by-id operation
// an administrator performs on it.
//
// It deliberately does NOT name the tenant holding the claim. The caller
// supplied only an id; telling it where that id already lives is the same
// placement disclosure OwningTenant refuses to make.
type IdentityClaimConflictError struct {
	// Kind is the record family.
	Kind IdentityKind
	// ID is the contested id.
	ID string
}

func (e *IdentityClaimConflictError) Error() string {
	return "tenant: " + string(e.Kind) + " id " + e.ID + " is already claimed"
}

// ErrIdentityClaimContended is returned when a claim could not be settled
// because the holder kept changing underneath it. It is a transient
// condition, distinct from a conflict with a stable holder.
var ErrIdentityClaimContended = errors.New("tenant: identity claim contended")

// IdentityClaimStaleError is returned when a release names a claim that is no
// longer the one stored: released already, or released and RE-CREATED since.
//
// It is the ABA guard. Two concurrent releases for one tenant both read the
// claim; the first succeeds; a concurrent create re-uses the id and writes a
// new claim whose TENANT is identical; and the second, stale release would
// match on tenant and delete the replacement, leaving a live record no by-id
// operation can reach. Tokens make the two generations distinguishable, and
// this is what the loser is told.
type IdentityClaimStaleError struct {
	// Kind is the record family.
	Kind IdentityKind
	// ID is the id whose claim was replaced.
	ID string
}

func (e *IdentityClaimStaleError) Error() string {
	return "tenant: the " + string(e.Kind) + " claim on " + e.ID +
		" is no longer the one this release names"
}

// claimTokenSeparator joins the tenant to the nonce inside a claim value.
//
// NUL is safe because validateTenantIDCharset rejects control characters in a
// tenant id, so it cannot occur in the first field and the split is
// unambiguous.
const claimTokenSeparator = "\x00"

// newClaimToken mints the value stored for a claim: the tenant, so Lookup can
// answer routing questions from the stored bytes alone, plus a random nonce
// that makes THIS claim distinguishable from any later claim of the same id
// by the same tenant.
//
// A random nonce rather than a store revision: the index must behave
// identically on all three state machines, and the only primitive it can rely
// on across them is byte equality through CompareAndDelete. KVEngine and
// PebbleStateMachine expose no revision through kvstore.KVStore at all — only
// MVCC has one — so a revision-based token would either work on one engine
// and not the others or require widening the store contract. A nonce needs
// nothing from the store beyond the comparison it already performs.
func newClaimToken(tenantID string) (string, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return tenantID + claimTokenSeparator + hex.EncodeToString(nonce), nil
}

// tenantFromClaimToken extracts the tenant a stored claim value names.
func tenantFromClaimToken(token string) string {
	if i := strings.Index(token, claimTokenSeparator); i >= 0 {
		return token[:i]
	}
	return token
}

// IdentityIndexError reports a failed identity-index operation.
type IdentityIndexError struct {
	// Op is the attempted operation: "record", "forget" or "lookup".
	Op string
	// Kind is the record family.
	Kind IdentityKind
	// ID is the record id.
	ID string
	// Err is the underlying cause.
	Err error
}

func (e *IdentityIndexError) Error() string {
	return "tenant: identity index " + e.Op + " failed for " + string(e.Kind) + " " + e.ID + ": " + e.Err.Error()
}

// Unwrap exposes the underlying cause to errors.Is and errors.As.
func (e *IdentityIndexError) Unwrap() error { return e.Err }

// Compile-time interface check.
var _ IdentityIndex = (*kvIdentityIndex)(nil)

// kvIdentityIndex is the KVStore-backed IdentityIndex. It holds a store
// SOURCE rather than a store because the two callers reach the same
// keyspace by different routes: the daemon's bootstrap path has a store
// confined to the system identity namespace before any StoreResolver
// exists, while the routed services have only the resolver. Both end up at
// the same physical keys, which is the point.
type kvIdentityIndex struct {
	store func(context.Context) (kvstore.KVStore, error)
	// home, when set, names the tenants whose records live in their home
	// store. They take no claim: see Record.
	home HomeLocator
	// noHome is set on a resolved index whose resolver is not a HomeLocator.
	// It serves lookups, but refuses to write a deletable tenant's claim and
	// entry: see ErrIdentityIndexNoHomeLocator.
	noHome bool
	// live, when set, answers whether a tenant id is tombstoned: deleting,
	// torn down, or an undone create. Record refuses a claim for such a
	// tenant (go-qrdb#1786). See Record for why the check follows the write.
	live tombstoneLookup
	// requireLive is set by both constructors: an index that cannot read
	// tombstones refuses a deletable tenant's shared claim, because nothing
	// else stops a claim written after the tenant's teardown listed its
	// entries. A resolver over a foreign or nil tenant service has an empty
	// tombstone reader slot, and a resolver from outside this package (one
	// that wraps NewStoreResolver's included) has none: each serves lookups
	// and its isolated tenants but writes no shared tenant's claim (Codex
	// rounds 4 and 5 on #2075). The fence alone does not suffice: a create
	// that starts after RemoveTenantClaims reads the fence that teardown
	// wrote, and only the tombstone refuses it.
	requireLive bool
	// afterClaim is a test seam: it runs between Record's claim write and its
	// liveness check, so a test can land a DeleteTenant in that window.
	afterClaim func()
	// afterFence is a test seam: it runs once Record has read the tenant's
	// teardown fence and found no tombstone, so a test can run a whole
	// teardown between the liveness check and the batch.
	afterFence func()
	// afterReadBack is a test seam: it runs when settleClaim has read a claim
	// back absent, so a test can land the first write after that read.
	afterReadBack func()
}

// NewIdentityIndex returns an IdentityIndex over a store that is ALREADY
// confined to the system tenant's identity namespace — the shape
// cmd/qrdbd's bootstrap store has, built with
// kvstore.NewNamespacedKVStore(raw, IdentityNamespace(tenantid.System)).
//
// Passing an unconfined store puts the index at the root of the shared
// keyspace instead of under "system/", where the resolver-backed readers
// will not find it. That divergence between a write path and a read path is
// the exact failure IdentityNamespace exists to prevent, so callers compose
// the prefix with that function and never by hand.
//
// liveness names the tenant service whose tombstones decide whether a
// deletable tenant may still take a claim: the first value that can read
// tombstones (both TenantService and the KV tenant service can) is the one
// used. An index built with none refuses every deletable tenant's claim with
// errIdentityIndexNoLiveness before it writes anything: without a tombstone
// read, a writer that starts after RemoveTenantClaims released the tenant's
// claims would commit a claim the teardown never sees (Codex round 3 on
// #2075, finding 3). The system tenant, which is never torn down, needs none.
func NewIdentityIndex(store kvstore.KVStore, liveness ...TenantServicer) (IdentityIndex, error) {
	if store == nil {
		return nil, ErrNilIdentityIndexStore
	}
	var live tombstoneLookup
	for _, svc := range liveness {
		if l := usableLiveness(svc); l != nil {
			live = l
			break
		}
	}
	return &kvIdentityIndex{
		store:       func(context.Context) (kvstore.KVStore, error) { return store, nil },
		live:        live,
		requireLive: true,
	}, nil
}

// NewResolvedIdentityIndex returns an IdentityIndex that reaches the system
// tenant's identity namespace through the StoreResolver on every operation.
//
// Resolving per operation rather than caching a store keeps the index on the
// same footing as every other resolver consumer: it observes the system
// store the resolver hands out now, not the one it handed out at
// construction.
//
// A resolver that is also a HomeLocator (the one NewStoreResolver returns
// is) decides which tenants take no claim at all (see Record). Any other
// resolver builds an index that serves lookups but refuses, with
// ErrIdentityIndexNoHomeLocator, to write a deletable tenant's claim. A
// resolver that cannot read tenant tombstones (one over a foreign tenant
// service) likewise refuses a shared tenant's claim with
// errIdentityIndexNoLiveness, as NewIdentityIndex does without a reader; an
// isolated tenant, which takes no claim, is still served (Codex round 4 on
// #2075). A nil pointer passed as a reader is no reader. A resolver from
// outside this package, including one that wraps NewStoreResolver's, cannot
// carry a reader, so it too writes no shared tenant's claim (Codex round 5
// on #2075).
func NewResolvedIdentityIndex(resolver StoreResolver) (IdentityIndex, error) {
	if resolver == nil {
		return nil, ErrNilIdentityIndexResolver
	}
	home, ok := resolver.(HomeLocator)
	var live tombstoneLookup
	if src, reads := resolver.(tombstoneSource); reads && !isNilPointer(src) {
		live = usableLiveness(src.liveness())
	}
	return &kvIdentityIndex{
		store: func(ctx context.Context) (kvstore.KVStore, error) {
			return resolver.Resolve(ctx, tenantid.System)
		},
		home:        home,
		noHome:      !ok,
		live:        live,
		requireLive: true,
	}, nil
}

// tombstoneSource is satisfied by the resolver NewStoreResolver returns: it
// hands the index the tenant service's tombstone lookup, so Record can refuse
// a claim for a tenant that is being torn down or gone.
type tombstoneSource interface {
	liveness() tombstoneLookup
}

// identityIndexKey composes the index key for a record. The kind segment keeps
// the families disjoint.
func identityIndexKey(kind IdentityKind, id string) string {
	return identityIndexKeyPrefix + string(kind) + "/" + id
}

// identityTenantEntryPrefix is the per-tenant index of the claims: one entry
// per claim a deletable tenant holds, at
// "__sys:identity_idx/by-tenant/{tenant}/{kind}/{id}", holding the token of
// the claim it was written for. DeleteTenant lists the tenant's own entries
// (RemoveTenantClaims) instead of scanning every identity in the deployment
// (go-qrdb#1787). The system tenant, which cannot be deleted, and a tenant
// whose identities live in its home store, which takes no claim, write none.
const identityTenantEntryPrefix = identityIndexKeyspace + "by-tenant/"

// identityTenantEntriesPrefix is the prefix of every entry of tenantID. The
// trailing separator keeps "acme" from listing "acme2"'s entries.
func identityTenantEntriesPrefix(tenantID string) string {
	return identityTenantEntryPrefix + tenantID + "/"
}

// identityTenantEntryKey is the per-tenant entry of tenantID's claim on id.
func identityTenantEntryKey(tenantID string, kind IdentityKind, id string) string {
	return identityTenantEntriesPrefix(tenantID) + string(kind) + "/" + id
}

// takesTenantEntry reports whether a claim of tenantID carries a per-tenant
// entry: every tenant but the system tenant, which is never torn down.
// checkEntryTenant refuses, before any key naming tenantID is built, a
// deletable tenant whose id is not a valid tenant id (a slash-bearing id
// would build an entry prefix inside another tenant's entries, go-qrdb#1787),
// and a deletable tenant's write on an index that cannot locate its home. The
// system tenant takes no entry and passes.
func (i *kvIdentityIndex) checkEntryTenant(tenantID string, writes bool) error {
	if !takesTenantEntry(tenantID) {
		return nil
	}
	if err := ValidateTenantIDShape(tenantID); err != nil {
		return err
	}
	if writes && i.noHome {
		return ErrIdentityIndexNoHomeLocator
	}
	return nil
}

// checkLiveness refuses a deletable tenant's shared claim on an index that
// requires a tombstone reader and has none (errIdentityIndexNoLiveness).
// Record asks only once the tenant is placed outside its home store: an
// isolated tenant takes no shared claim, and needs no reader.
// inHome reports whether tenantID's records live in its home store, where
// they take no claim: false on an index that locates no homes.
func (i *kvIdentityIndex) inHome(ctx context.Context, tenantID string) (bool, error) {
	if i.home == nil {
		return false, nil
	}
	return i.home.InHome(ctx, tenantID)
}

func (i *kvIdentityIndex) checkLiveness(tenantID string) error {
	if takesTenantEntry(tenantID) && i.requireLive && i.live == nil {
		return errIdentityIndexNoLiveness
	}
	return nil
}

// usableLiveness returns v's tombstone reader, or nil when v has none or is
// a nil pointer: a typed nil *TenantService satisfies the interface and
// compares unequal to nil, and its deletedAt would panic on first use (Codex
// round 4 on #2075).
func usableLiveness(v any) tombstoneLookup {
	l, ok := v.(tombstoneLookup)
	if !ok || isNilPointer(l) {
		return nil
	}
	return l
}

// isNilPointer reports whether v is nil or holds a nil pointer.
func isNilPointer(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// errIdentityIndexNoLiveness refuses a deletable tenant's claim on an index
// built by NewIdentityIndex without a tenant service that reads tombstones.
var errIdentityIndexNoLiveness = errors.New("tenant: identity index cannot read tenant tombstones; a deletable tenant's claim is refused")

func takesTenantEntry(tenantID string) bool {
	return !tenantid.IsSystem(tenantID)
}

// identityIndexKeyspace is the prefix every key of the identity index lives
// under (identityidx.Keyspace): the claims, the per-tenant entries, the
// teardown fences and the release markers.
const identityIndexKeyspace = identityidx.Keyspace

// identityFenceKeyPrefix holds one teardown fence per deletable tenant, at
// "__sys:identity_idx/fence/{tenant}". Its value is a nonce RemoveTenantClaims
// rewrites before it lists the tenant's entries. It is absent until the tenant
// id is first torn down and is never deleted afterwards (go-qrdb#1786).
//
// A claim of a deletable tenant is written in a batch guarded on the fence
// being unchanged since the writer read it. A teardown that rewrote the fence
// after that read refuses the batch, so a create that resolved the tenant
// live, then paused while the teardown listed and removed the tenant's
// entries, cannot commit a claim and an entry the teardown never saw.
const identityFenceKeyPrefix = identityIndexKeyspace + "fence/"

func identityFenceKey(tenantID string) string {
	return identityFenceKeyPrefix + tenantID
}

// ErrIdentityFenceUnavailable is returned when a deletable tenant's claim is
// prepared through an IdentityIndex that cannot fence it against the tenant's
// teardown (it does not implement IdentityClaimFencer). The claim is refused,
// never written unfenced.
var ErrIdentityFenceUnavailable = errors.New("tenant: identity index cannot fence the tenant's teardown")

// IdentityClaimFencer is implemented by an IdentityIndex whose PrepareClaim
// writes a deletable tenant's claim. A caller that folds PrepareClaim's
// writes into its own guarded batch adds ClaimFence's guards to that batch,
// so a teardown that ran since the read refuses it (go-qrdb#1786).
type IdentityClaimFencer interface {
	// ClaimFence reads tenantID's teardown fence and returns the guard
	// "fence unchanged since this read", or no guard for the system tenant,
	// which is never torn down. A tenant already tombstoned is refused with
	// *TenantDeletedError when the index can read tombstones.
	ClaimFence(ctx context.Context, tenantID string) ([]kvstore.Guard, error)
}

// ClaimFenceGuards returns the fence guards a batch carrying a claim that
// index.PrepareClaim made for tenantID must add. It refuses a deletable tenant
// whose index cannot fence with ErrIdentityFenceUnavailable.
func ClaimFenceGuards(ctx context.Context, index IdentityIndex, tenantID string) ([]kvstore.Guard, error) {
	if !takesTenantEntry(tenantID) {
		return nil, nil
	}
	fencer, ok := index.(IdentityClaimFencer)
	if !ok {
		return nil, ErrIdentityFenceUnavailable
	}
	return fencer.ClaimFence(ctx, tenantID)
}

// ClaimFenceMoved reports whether any of the fence guards ClaimFenceGuards
// returned no longer holds in store: a teardown of the tenant ran since the
// read. A caller whose batch was refused asks it to tell a retiring tenant
// from a uniqueness conflict.
func ClaimFenceMoved(ctx context.Context, store kvstore.KVStore, guards []kvstore.Guard) (bool, error) {
	for _, g := range guards {
		value, err := store.Get(ctx, g.Key)
		if err != nil {
			return false, err
		}
		if string(value) != string(g.Value) {
			return true, nil
		}
	}
	return false, nil
}

// errPrepareClaimPlacementUnknown refuses PrepareClaim for a deletable tenant
// on an index that locates tenants' home stores: PrepareClaim cannot ask the
// locator where the tenant's records live, so it cannot know whether Record
// would claim the id at all. Record resolves the placement.
var errPrepareClaimPlacementUnknown = errors.New("tenant: PrepareClaim cannot resolve a deletable tenant's placement on an index that locates home stores; use Record")

// ErrIdentityTenantRetiring is returned when a claim's batch was refused
// because its tenant's teardown fence moved since the claim was prepared.
var ErrIdentityTenantRetiring = errors.New("tenant: the tenant is being torn down")

// readFence reads tenantID's teardown fence and returns the guard that holds
// while it is unchanged: its current value, or absent.
func readFence(ctx context.Context, store kvstore.KVStore, tenantID string) (kvstore.Guard, error) {
	key := identityFenceKey(tenantID)
	value, err := store.Get(ctx, key)
	if err != nil {
		return kvstore.Guard{}, err
	}
	if len(value) == 0 {
		return kvstore.Guard{Key: key}, nil
	}
	return kvstore.Guard{Key: key, Value: value}, nil
}

// writeFence stores a fresh nonce in tenantID's teardown fence, so every
// guard a writer took on the fence's earlier value fails.
func writeFence(ctx context.Context, store kvstore.KVStore, tenantID string) error {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	return store.Put(ctx, identityFenceKey(tenantID), []byte(hex.EncodeToString(nonce)))
}

// refuseIfTombstoned refuses a deletable tenant that is already tombstoned,
// before any claim of it is written. The fence alone cannot: a writer that
// read the fence after a completed teardown rewrote it holds a guard that
// still matches.
func (i *kvIdentityIndex) refuseIfTombstoned(ctx context.Context, tenantID string) error {
	if i.live == nil || !takesTenantEntry(tenantID) {
		return nil
	}
	at, tombstoned, err := i.live.deletedAt(ctx, tenantID)
	if err != nil {
		return err
	}
	if tombstoned {
		return &TenantDeletedError{TenantID: tenantID, DeletedAt: at}
	}
	return nil
}

// ClaimFence implements IdentityClaimFencer.
func (i *kvIdentityIndex) ClaimFence(ctx context.Context, tenantID string) ([]kvstore.Guard, error) {
	if tenantid.IsSystem(tenantID) {
		return nil, nil
	}
	if err := i.checkEntryTenant(tenantID, true); err != nil {
		return nil, &IdentityIndexError{Op: "claim_fence", Err: err}
	}
	if err := i.checkLiveness(tenantID); err != nil {
		return nil, &IdentityIndexError{Op: "claim_fence", Err: err}
	}
	store, err := i.store(ctx)
	if err != nil {
		return nil, err
	}
	// The caller folds the claim into ONE guarded batch with its record, as
	// Record does; a store that only claims to batch would split it, so it
	// is refused here as Record refuses it (Codex round 3 on #2075).
	if _, ok := store.(kvstore.MultiGuardedBatchKVStore); !ok || !kvstore.HasGuardedBatch(store) {
		return nil, ErrIdentityStoreNotAtomic
	}
	fence, err := readFence(ctx, store, tenantID)
	if err != nil {
		return nil, err
	}
	if err := i.refuseIfTombstoned(ctx, tenantID); err != nil {
		return nil, err
	}
	return []kvstore.Guard{fence}, nil
}

// Record implements IdentityIndex.
//
// It CLAIMS the id: it succeeds only when this call is the one that created
// the entry. A pre-existing entry is refused whatever tenant holds it —
// including this one.
//
// Refusing the holder's own re-claim is deliberate. Treating it as success
// would mean a create could proceed on a claim it did not win, and a delete
// running concurrently would then release the claim out from under the record
// that create had just written: a record with no entry, unroutable by id
// forever, produced by an ordinary same-tenant delete-then-recreate race. A
// claim either was won here or the operation does not proceed.
//
// The cost is that a create which dies after claiming leaves the id claimed
// with no record behind it. That id is simply never reused — Snowflakes and
// UUIDs are not scarce — and refusing is the safe direction: it fails a
// create rather than producing an inconsistent pair.
//
// A tenant whose records live in its home store claims nothing: Record writes
// no entry and returns an empty token, which every caller already reads as
// "nothing to release". An isolated tenant's ids are resolved in its own
// tenant and nowhere else (architecture.md "Identity routing without a global
// index"), so an entry would only put the id and the tenant in the system
// shard, which is what isolation keeps out of it.
func (i *kvIdentityIndex) Record(ctx context.Context, kind IdentityKind, id, tenantID string) (string, error) {
	if id == "" {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: ErrEmptyIdentityID}
	}
	// Canonicalize so the empty id and tenantid.System — the same tenant —
	// cannot be stored as two different values and route two different ways.
	if tenantid.IsSystem(tenantID) {
		tenantID = tenantid.System
	}
	if err := i.checkEntryTenant(tenantID, true); err != nil {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: err}
	}
	store, err := i.store(ctx)
	if err != nil {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: err}
	}
	// A deletable tenant's teardown fence is read BEFORE its placement is
	// resolved, and the batch is guarded on that read (Codex round 3 on
	// #2075). Read after the placement, a create undone and its id reused
	// for an isolated tenant in between would leave a fence that matches the
	// new generation, and this request, which resolved the old one's prefix
	// placement, would write its claim into the system store.
	//
	// A tenant already placed in its home store returns at once, before the
	// fence is read: its create takes no claim, so it never depends on the
	// system identity store being readable (Codex round 5 on #2075). The
	// placement is asked again AFTER the fence read, and only a placement
	// still shared then is claimed: that second answer is the one the fence
	// covers, so the reuse case above still refuses the batch.
	inHome, herr := i.inHome(ctx, tenantID)
	if herr != nil {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: herr}
	}
	if inHome {
		return "", nil
	}
	var fence kvstore.Guard
	if takesTenantEntry(tenantID) {
		f, ferr := readFence(ctx, store, tenantID)
		if ferr != nil {
			return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: ferr}
		}
		fence = f
		inHome, herr = i.inHome(ctx, tenantID)
		if herr != nil {
			return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: herr}
		}
		if inHome {
			return "", nil
		}
	}
	if err := i.checkLiveness(tenantID); err != nil {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: err}
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: ErrIdentityStoreNotAtomic}
	}
	// A deletable tenant's claim carries its per-tenant entry, and the two are
	// written in one guarded batch; a store without one is refused, never
	// downgraded to two writes. The system tenant's claim is a single key, so
	// PutIfAbsent is already atomic for it and a store whose state machine has
	// no transaction plane still serves it; its errored write is read back,
	// never proposed again (settleClaim).
	var batch kvstore.MultiGuardedBatchKVStore
	if takesTenantEntry(tenantID) {
		b, ok := store.(kvstore.MultiGuardedBatchKVStore)
		if !ok || !kvstore.HasGuardedBatch(store) {
			return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: ErrIdentityStoreNotAtomic}
		}
		batch = b
	}

	token, terr := newClaimToken(tenantID)
	if terr != nil {
		return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: terr}
	}
	key := identityIndexKey(kind, id)

	// The claim and a deletable tenant's per-tenant entry are written in ONE
	// guarded batch, on the claim key being absent (go-qrdb#1787): either both
	// land or neither does. No claim of such a tenant ever exists without its
	// entry, so a teardown that lists the tenant's entries finds every claim
	// it holds; and a refused claim writes nothing, so it can never overwrite
	// the entry of a concurrent create that holds the claim. An entry already
	// stored at the key with no claim (one a stopped teardown or release left)
	// is overwritten, which is right: the claim this batch takes is the only
	// one the entry can name.
	writes := []kvstore.KV{{Key: key, Value: []byte(token)}}
	entry := ""
	if takesTenantEntry(tenantID) {
		entry = identityTenantEntryKey(tenantID, kind, id)
		writes = append(writes, kvstore.KV{Key: entry, Value: []byte(token)})
	}
	// The batch is also guarded on this token's release marker being absent
	// (identityReleasedKey): a take-back writes the marker, so a proposal of
	// this batch still in flight when its claim was taken back can never
	// land afterwards on the absent key (Codex round 3 on #2075).
	//
	// A deletable tenant's batch is guarded on its teardown fence being
	// unchanged since Record read it (go-qrdb#1786). The fence is read, and
	// the tombstone checked, ONCE, and every attempt carries that first
	// fence. A teardown that rewrote the fence since may have listed the
	// tenant's entries before this batch's entry existed; and a retry that
	// read the fence afresh could write into whatever tenant holds the id by
	// then (a create undone and its id reused), so a refused batch whose
	// fence moved returns ErrIdentityTenantRetiring instead of retrying
	// (Codex round 2 on #2075).
	guards := []kvstore.Guard{{Key: key}, {Key: identityReleasedKey(token)}}
	if entry != "" {
		if terr := i.refuseIfTombstoned(ctx, tenantID); terr != nil {
			return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: terr}
		}
		if i.afterFence != nil {
			i.afterFence()
		}
		guards = append(guards, fence)
	}
	claim := func(ctx context.Context) (bool, error) {
		if batch == nil {
			return atomicStore.PutIfAbsent(ctx, key, []byte(token))
		}
		return batch.PutAllIfAllUnchanged(ctx, guards, writes)
	}

	// outstanding is set once a proposal of this token went unanswered: it
	// may still be pending, and land later on an absent key. Every exit that
	// reports a loss (a conflict, contention, a retiring tenant, an unsettled
	// error) first fences it (lose): the release marker refuses that
	// proposal from then on, and a claim and entry it landed meanwhile are
	// deleted. Without that, a conflict reported while it was pending, then
	// the holder's release, would let it write a claim no caller holds the
	// token of (Codex round 5 on #2075). A loss that cannot be fenced is
	// reported as the storage error, never as a definitive conflict. The
	// system tenant's bare PutIfAbsent carries no marker guard and is not
	// fenced; its errored write is only read back (settleClaim).
	outstanding := false
	lose := func(err error) (string, error) {
		if !outstanding || batch == nil {
			return "", err
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordReadBackTimeout)
		derr := takeBackClaim(cleanup, atomicStore, batch, key, entry, token)
		cancel()
		if derr != nil {
			return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: errors.Join(errIdentityClaimUnsettled, derr)}
		}
		return "", err
	}

	// Two attempts, not a loop: a refused claim whose holder has since been
	// released (a concurrent delete) is retried once, with the same token
	// and the same fence, rather than reported as a conflict with nobody. A
	// second refusal with no holder is contention, and reporting that is
	// more honest than spinning.
	for attempt := 0; attempt < 2; attempt++ {
		applied, perr := claim(ctx)
		if perr != nil {
			if !errors.Is(perr, kvstore.ErrNotApplied) {
				outstanding = true
			}
			var serr error
			reproposed := false
			applied, serr = i.settleClaim(ctx, store, key, token, claim, batch != nil, perr, &reproposed)
			if serr != nil {
				return lose(&IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: serr})
			}
			if applied && ctx.Err() != nil {
				// Ours, but the caller is gone and will never receive the
				// token to release it: take the claim and its entry back.
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordReadBackTimeout)
				derr := takeBackClaim(cleanup, atomicStore, batch, key, entry, token)
				cancel()
				return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: errors.Join(ctx.Err(), derr)}
			}
			if applied && reproposed {
				// The claim landed from one of two proposals, and the other
				// may still be pending. Once a normal Forget deletes the
				// claim, that proposal's guards (claim absent, marker
				// absent, fence unchanged) would all hold again, and it would
				// restore the deleted identity. The release marker refuses it
				// from here; the claim itself is untouched (Codex round 4 on
				// #2075). A marker that cannot be written leaves the claim
				// unfenced, so it is taken back and the create fails.
				if merr := atomicStore.Put(ctx, identityReleasedKey(token), []byte{1}); merr != nil {
					cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordReadBackTimeout)
					derr := takeBackClaim(cleanup, atomicStore, batch, key, entry, token)
					cancel()
					return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: errors.Join(merr, derr)}
				}
			}
		}
		if applied {
			if lerr := i.refuseIfNotLive(ctx, atomicStore, batch, key, entry, token, tenantID); lerr != nil {
				return "", &IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: lerr}
			}
			return token, nil
		}
		_, held, herr := i.holder(ctx, store, key)
		if herr != nil {
			return lose(&IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: herr})
		}
		if held {
			return lose(&IdentityClaimConflictError{Kind: kind, ID: id})
		}
		if entry != "" {
			moved, merr := ClaimFenceMoved(ctx, store, guards[2:])
			if merr != nil {
				return lose(&IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: merr})
			}
			if moved {
				return lose(&IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: ErrIdentityTenantRetiring})
			}
		}
	}
	return lose(&IdentityIndexError{Op: "record", Kind: kind, ID: id, Err: ErrIdentityClaimContended})
}

// settleClaim learns the outcome of a claim write whose store reported an
// error (Codex round 2 on #2075). A store may report an error for a write
// that committed, or that is still in flight and commits later (a lost
// reply, a timeout racing the apply), so neither the error nor one absent
// read-back settles it: the write can land after the read.
//
// While the claim reads absent it proposes the SAME write again, same token
// and same guards, until a proposal is answered. That answer fixes the
// outcome. Applied: the key holds this token, and the first write, whenever
// it lands, is refused by its own guard on the key being absent. Refused:
// the key holds a claim, which is this token's when the first write landed
// meanwhile and is read back as ours, or the tenant's fence moved, which
// refuses the first write too, since it carries the same fence. Either way
// no claim with this token can appear after Record returns without Record
// having returned the token. Nor after a take-back: the take-back writes
// the token's release marker, and every proposal of the batch is guarded on
// that marker being absent, so neither the first write nor a re-proposal
// can land on the key once its claim was taken back (Codex round 3 on #2075).
// A store with no guarded batch (a system-tenant PutIfAbsent) has no marker
// guard, so its write is read back and never proposed again. A definite refusal (kvstore.ErrNotApplied)
// wrote nothing and settles at once.
//
// The reads and proposals run on a bounded context the caller's cancel
// cannot stop, since the error is often that very cancel. When the bound
// runs out with the outcome still unknown, the error is returned with the
// store's.
func (i *kvIdentityIndex) settleClaim(ctx context.Context, store kvstore.KVStore, key, token string, claim func(context.Context) (bool, error), repropose bool, perr error, reproposed *bool) (bool, error) {
	if errors.Is(perr, kvstore.ErrNotApplied) {
		return false, perr
	}
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordReadBackTimeout)
	defer cancel()
	// last is the newest unanswered read or proposal; perr is joined in
	// separately when the bound runs out.
	var last error
	for {
		value, held, herr := i.holder(settleCtx, store, key)
		switch {
		case herr != nil:
			last = herr
		case held:
			return value == token, nil
		case !repropose:
			// A bare PutIfAbsent carries no release-marker guard, so a
			// second proposal of it could land after a take-back: read only.
			last = errIdentityClaimUnsettled
		default:
			if i.afterReadBack != nil {
				i.afterReadBack()
			}
			*reproposed = true
			applied, err := claim(settleCtx)
			if err == nil {
				if applied {
					return true, nil
				}
				// Refused: read back once more. A claim holding this token
				// is the first write, landed since the read above.
				value, held, herr := i.holder(settleCtx, store, key)
				if herr != nil {
					return false, errors.Join(perr, herr)
				}
				return held && value == token, nil
			}
			// Unanswered, or answered "not applied", which says nothing of
			// the first write: read it back again.
			last = err
		}
		select {
		case <-settleCtx.Done():
			return false, errors.Join(perr, last, settleCtx.Err())
		case <-time.After(settleRetryInterval):
		}
	}
}

// settleRetryInterval spaces settleClaim's read-backs of a claim whose
// outcome is still unknown.
const settleRetryInterval = 10 * time.Millisecond

// recordReadBackTimeout bounds Record's read-back, and take-back, of a claim
// batch whose outcome the store did not report.
const recordReadBackTimeout = 5 * time.Second

// errIdentityClaimUnsettled is the cause settleClaim reports when a claim
// it may not propose again still reads absent at the end of its bound.
var errIdentityClaimUnsettled = errors.New("tenant: identity claim outcome unknown")

// identityReleasedKeyPrefix holds one release marker per claim token a
// take-back removed, at "__sys:identity_idx/released/{nonce}". Every claim
// batch is guarded on its token's marker being absent, so a proposal of the
// batch still in flight when the claim was taken back is refused when it
// lands (Codex round 3 on #2075). A marker is written by a take-back (a
// canceled or refused Record) and by a Record whose claim settled after it
// proposed the batch a second time, since the other proposal may still be
// pending and would land once a normal release deleted the claim (Codex
// round 4 on #2075). A normal release writes none, so markers stay bounded
// by those rare paths. A marker is never deleted: a proposal may land at
// any later time.
const identityReleasedKeyPrefix = identityIndexKeyspace + "released/"

// identityReleasedKey is the release marker of the claim token names. The
// token's random nonce identifies the attempt; its tenant is not needed.
func identityReleasedKey(token string) string {
	nonce := token
	if i := strings.Index(token, claimTokenSeparator); i >= 0 {
		nonce = token[i+len(claimTokenSeparator):]
	}
	return identityReleasedKeyPrefix + nonce
}

// refuseIfNotLive is Record's liveness check (go-qrdb#1786). It runs AFTER the
// claim is written, and that order is what makes it atomic against a
// teardown. DeleteTenant writes the tombstone first and sweeps the tenant's
// claims afterwards (RemoveTenantClaims); Record writes its claim and per-tenant
// entry in one batch first and reads the tombstone afterwards. Both go through one linearizable store
// order, so either the tombstone read here sees the teardown's tombstone, and
// the claim and its entry are taken back (takeBackClaim) and the create refused, or the
// read ran before the tombstone was written, so the claim and its entry were
// written before it too, and the removal, which lists the tenant's entries
// after the tombstone, finds and removes it.
// A plain check-then-write leaves the window in between: a tombstone and a
// sweep both landing after the check and before the write.
//
// Any tombstone refuses: a retired id is retired for good, and an undone
// create's tombstone is removed before its id is created again
// (commitCreate). A failed read refuses too: fail closed.
func (i *kvIdentityIndex) refuseIfNotLive(ctx context.Context, store kvstore.AtomicKVStore, batch kvstore.MultiGuardedBatchKVStore, key, entry, token, tenantID string) error {
	if i.live == nil || tenantid.IsSystem(tenantID) {
		return nil
	}
	if i.afterClaim != nil {
		i.afterClaim()
	}
	at, tombstoned, err := i.live.deletedAt(ctx, tenantID)
	if err == nil && !tombstoned {
		return nil
	}
	refusal := err
	if err == nil {
		refusal = &TenantDeletedError{TenantID: tenantID, DeletedAt: at}
	}
	// Take the claim and its entry back. The entry goes too, since a
	// teardown that listed the tenant's entries before it was written cannot
	// remove it. The take-back runs on a context the request cannot cancel:
	// the teardown has already finished or will not see this entry, so a
	// cleanup the caller's cancel stopped halfway would leave the entry for
	// good.
	// The bound is Record's read-back bound, so a store that never answers
	// cannot hold the request forever (Codex round 3 on #2075).
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordReadBackTimeout)
	defer cancel()
	if derr := takeBackClaim(cleanup, store, batch, key, entry, token); derr != nil {
		return errors.Join(refusal, derr)
	}
	return refusal
}

// takeBackClaim removes a refused claim at key and its per-tenant entry, each
// only while it still holds token: the teardown may already have taken one of
// them, and a later holder's claim is not ours. A deletable tenant's claim and
// entry go in ONE guarded batch, so a stop between two writes cannot leave the
// entry behind. The batch also writes the token's release marker
// (identityReleasedKey), which refuses a proposal of the claim still in
// flight. When that batch is refused (one of the two is already gone or
// replaced), each is removed on its own guard instead.
func takeBackClaim(ctx context.Context, store kvstore.AtomicKVStore, batch kvstore.MultiGuardedBatchKVStore, key, entry, token string) error {
	released := identityReleasedKey(token)
	if batch != nil {
		guards := []kvstore.Guard{{Key: key, Value: []byte(token)}}
		writes := []kvstore.KV{{Key: key, Delete: true}}
		if entry != "" {
			guards = append(guards, kvstore.Guard{Key: entry, Value: []byte(token)})
			writes = append(writes, kvstore.KV{Key: entry, Delete: true})
		}
		writes = append(writes, kvstore.KV{Key: released, Value: []byte{1}})
		applied, err := batch.PutAllIfAllUnchanged(ctx, guards, writes)
		if err != nil {
			return err
		}
		if applied {
			return nil
		}
		// One of the two is already gone or replaced. The marker still goes
		// first, so a proposal of this token in flight is refused from here.
		if err := store.Put(ctx, released, []byte{1}); err != nil {
			return err
		}
	}
	if _, err := store.CompareAndDelete(ctx, key, []byte(token)); err != nil {
		return err
	}
	if entry != "" {
		if _, err := store.CompareAndDelete(ctx, entry, []byte(token)); err != nil {
			return err
		}
	}
	return nil
}

// Forget implements IdentityIndex. It releases only a claim the named tenant
// holds, so one tenant's delete path can never release another's and free the
// id for capture.
//
// The release is GUARDED: it deletes only if the stored value is still this
// tenant's, evaluated in one operation by the store. A read, a compare and
// then a plain delete is not the same thing, and the difference is a real
// defect the hosted review of #41 caught — two releasers both read holder A,
// the first deletes, tenant B legitimately claims the now-absent id with
// PutIfAbsent, and the second delete removes B's claim, leaving B holding a
// record with no routing entry. No amount of re-reading closes that, because
// the window is between the read and the delete.
//
// A guard that refuses is not an error: the claim was already released, or
// already belongs to someone else, and either way this call has nothing to
// do. It is reported the same way an absent claim is.
func (i *kvIdentityIndex) Forget(ctx context.Context, kind IdentityKind, id, token string) error {
	if id == "" {
		return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: ErrEmptyIdentityID}
	}
	if token == "" {
		return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: ErrEmptyClaimToken}
	}
	store, err := i.store(ctx)
	if err != nil {
		return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: err}
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: ErrIdentityStoreNotAtomic}
	}

	key := identityIndexKey(kind, id)
	// A deletable tenant's claim and its entry are deleted in ONE batch,
	// guarded on the claim holding this token (Codex round 4 on #2075). Two
	// deletes could stop between them: the claim gone, the entry left, and a
	// retry that finds no claim (ReconcileDeletedIdentity) never reaches the
	// entry. The entry needs no guard of its own: it is written only with
	// the claim, so while the claim holds this token the entry is ours.
	if holder := tenantFromClaimToken(token); takesTenantEntry(holder) {
		if batch, ok := store.(kvstore.MultiGuardedBatchKVStore); ok && kvstore.HasGuardedBatch(store) {
			entry := identityTenantEntryKey(holder, kind, id)
			applied, berr := batch.PutAllIfAllUnchanged(ctx,
				[]kvstore.Guard{{Key: key, Value: []byte(token)}},
				[]kvstore.KV{{Key: key, Delete: true}, {Key: entry, Delete: true}})
			if berr != nil {
				return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: berr}
			}
			if applied {
				return nil
			}
		}
	}
	deleted, derr := atomicStore.CompareAndDelete(ctx, key, []byte(token))
	if derr != nil {
		return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: derr}
	}
	if !deleted {
		// The guard refused. Absent means the claim is already gone and this
		// release has only its entry left to do; PRESENT means it was
		// replaced by a newer claim that is not ours to delete.
		if _, held, herr := i.holder(ctx, store, key); herr != nil {
			return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: herr}
		} else if held {
			return &IdentityClaimStaleError{Kind: kind, ID: id}
		}
	}

	// Then the claim's per-tenant entry, guarded on the same token: a later
	// Record of the id in the same tenant writes its own token there with its
	// claim, and that entry is not ours. A stop between the two deletes leaves
	// an entry with no claim, which is harmless: the next Record of the id
	// overwrites it, and the tenant's teardown removes it.
	if holder := tenantFromClaimToken(token); takesTenantEntry(holder) {
		entry := identityTenantEntryKey(holder, kind, id)
		if _, err := atomicStore.CompareAndDelete(ctx, entry, []byte(token)); err != nil {
			return &IdentityIndexError{Op: "forget", Kind: kind, ID: id, Err: err}
		}
	}
	return nil
}

// holder reads the tenant currently holding a claim. held is false when the
// key is absent.
func (i *kvIdentityIndex) holder(ctx context.Context, store kvstore.KVStore, key string) (string, bool, error) {
	value, err := store.Get(ctx, key)
	if err != nil {
		return "", false, err
	}
	if len(value) == 0 {
		return "", false, nil
	}
	return string(value), true, nil
}

// Lookup implements IdentityIndex.
func (i *kvIdentityIndex) Lookup(ctx context.Context, kind IdentityKind, id string) (Claim, bool, error) {
	if id == "" {
		return Claim{}, false, &IdentityIndexError{Op: "lookup", Kind: kind, ID: id, Err: ErrEmptyIdentityID}
	}
	store, err := i.store(ctx)
	if err != nil {
		return Claim{}, false, &IdentityIndexError{Op: "lookup", Kind: kind, ID: id, Err: err}
	}
	value, err := store.Get(ctx, identityIndexKey(kind, id))
	if err != nil {
		return Claim{}, false, &IdentityIndexError{Op: "lookup", Kind: kind, ID: id, Err: err}
	}
	if len(value) == 0 {
		return Claim{}, false, nil
	}
	token := string(value)
	return Claim{Tenant: tenantFromClaimToken(token), Token: token}, true, nil
}

// PrepareClaim implements IdentityIndex. See the interface doc: this touches
// no store at all, so canonicalizing tenantID is the only work — the same
// canonicalization Record applies, so a claim prepared here and one Record
// would have written are byte-for-byte identical.
func (i *kvIdentityIndex) PrepareClaim(kind IdentityKind, id, tenantID string) ([]kvstore.KV, string, error) {
	if id == "" {
		return nil, "", &IdentityIndexError{Op: "prepare_claim", Kind: kind, ID: id, Err: ErrEmptyIdentityID}
	}
	if tenantid.IsSystem(tenantID) {
		tenantID = tenantid.System
	}
	if err := i.checkEntryTenant(tenantID, true); err != nil {
		return nil, "", &IdentityIndexError{Op: "prepare_claim", Kind: kind, ID: id, Err: err}
	}
	if err := i.checkLiveness(tenantID); err != nil {
		return nil, "", &IdentityIndexError{Op: "prepare_claim", Kind: kind, ID: id, Err: err}
	}
	// Record writes no claim for a tenant whose records live in its home
	// store (HomeLocator.InHome), and PrepareClaim has no context to ask. On
	// an index that locates homes, a deletable tenant's placement is unknown
	// here, so its claim is refused rather than prepared as a global claim
	// and entry Record would never write (Codex round 2 on #2075).
	if i.home != nil && takesTenantEntry(tenantID) {
		return nil, "", &IdentityIndexError{Op: "prepare_claim", Kind: kind, ID: id, Err: errPrepareClaimPlacementUnknown}
	}
	token, err := newClaimToken(tenantID)
	if err != nil {
		return nil, "", &IdentityIndexError{Op: "prepare_claim", Kind: kind, ID: id, Err: err}
	}
	writes := []kvstore.KV{{Key: identityIndexKey(kind, id), Value: []byte(token)}}
	if takesTenantEntry(tenantID) {
		writes = append(writes, kvstore.KV{Key: identityTenantEntryKey(tenantID, kind, id), Value: []byte(token)})
	}
	return writes, token, nil
}

// ReconcileDeletedIdentity releases a claim an interrupted delete left behind:
// the record is gone but its entry survives, because the delete failed between
// removing the record and releasing the claim.
//
// It exists so a delete is RECOVERABLE BY RETRY rather than atomic. The claim
// and the record live in different stores — the claim in the system tenant's
// identity namespace, the record in the tenant's own, which for a barrier
// tenant is reached through an entirely different wrapper — and kvstore.KVStore
// offers no transaction handle spanning them. Compensation plus an idempotent
// retry is the honest shape at this layer; a multi-key transaction here would
// mean plumbing one through the store interface.
//
// The delete removes the record LAST, so "record absent" means every other
// index entry is already gone and the claim is the only thing that can remain.
// Releasing it here therefore COMPLETES the delete rather than papering over a
// half-finished one.
//
// The claim is deliberately NOT released first. Between releasing it and
// removing the record the id would be claimable, and another tenant taking it
// — which is the capture defence working as designed for a caller-supplied id
// — would leave the original tenant's retry refused by the holder guard while
// its record still existed: listed, undeletable, unroutable by id. That is the
// state this function exists to eliminate, so the window must not exist.
//
// It reports whether a claim was released. False with a nil error means the id
// was genuinely absent — a delete of something that never existed — and the
// caller keeps its not-found answer.
func ReconcileDeletedIdentity(ctx context.Context, index IdentityIndex, kind IdentityKind, id, owner string) (bool, error) {
	if index == nil || id == "" {
		return false, nil
	}
	claim, held, err := index.Lookup(ctx, kind, id)
	if err != nil {
		return false, err
	}
	if !held {
		return false, nil
	}
	if tenantid.IsSystem(owner) {
		owner = tenantid.System
	}
	if claim.Tenant != owner {
		// Someone else holds it. Not ours to release, and Forget would refuse
		// anyway — say so by declining rather than by surfacing a conflict the
		// caller cannot act on.
		return false, nil
	}
	// Guarded on the token READ ABOVE: if a newer claim replaced it between
	// the read and here, the release refuses rather than deleting the
	// replacement, and this reports that it released nothing.
	if ferr := index.Forget(ctx, kind, id, claim.Token); ferr != nil {
		var stale *IdentityClaimStaleError
		if errors.As(ferr, &stale) {
			return false, nil
		}
		return false, ferr
	}
	return true, nil
}

// OwningTenant returns the tenant a by-id operation must be routed to.
//
// It is the single read-path rule shared by every router, because "which
// store holds this id" must not be answered two slightly different ways in
// two packages:
//
//   - No index, or no entry for the id: the caller's own tenant. Absence
//     means "held nowhere else", so the operation stays exactly as
//     confined as it was before this index existed. It never widens reach.
//
//   - An entry the caller is entitled to reach — its own tenant, or any
//     tenant when the caller is the system tenant: that tenant. This is the
//     same reconciliation CreateUser and ListUsers already apply through
//     EffectiveTenant, applied to a tenant the index supplies rather than
//     one the client typed.
//
//   - An entry the caller is NOT entitled to reach: the caller's own
//     tenant, where the id is genuinely absent and the store answers with
//     its ordinary not-found. Returning CrossTenantDeniedError here would
//     be a cross-tenant existence oracle: the caller supplied only an id and
//     a denial would confirm both that the record exists and where it lives.
//     A caller who names another tenant EXPLICITLY still gets the denial
//     from EffectiveTenant, because there the caller already knows what it
//     asked for.
//
// A lookup failure is returned, never swallowed. In particular a sealed
// barrier surfaces ErrTenantSealed from the routing that follows, so the
// operation fails closed rather than reading somewhere else.
func OwningTenant(ctx context.Context, index IdentityIndex, kind IdentityKind, id, op string) (string, error) {
	caller := FromContext(ctx)
	if index == nil || id == "" {
		// An empty id is not this function's error to report. Routing to the
		// caller's own tenant lets the store answer with the ValidationError
		// its callers already expect, instead of an index error that
		// describes the lookup rather than the request.
		return caller, nil
	}
	claim, ok, err := index.Lookup(ctx, kind, id)
	if err != nil {
		return "", err
	}
	if !ok {
		return caller, nil
	}
	effective, err := EffectiveTenant(ctx, claim.Tenant, op)
	if err != nil {
		var denied *CrossTenantDeniedError
		if errors.As(err, &denied) {
			return caller, nil
		}
		return "", err
	}
	return effective, nil
}
