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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// AuditActionTenantDeleted is the audit action of a completed DeleteTenant.
// Its attributes carry tenant_id, deletion_id and actor_tenant, and the
// identities the teardown removed, users_removed and roles_removed, or
// identities_not_counted when the tenant's home was not read (go-qrdb#1783).
const AuditActionTenantDeleted = "tenant_deleted"

// IdentityRelease counts a tenant's identities, per kind: the counts its
// tenant_deleted event carries (IdentityCounter).
type IdentityRelease struct {
	Users  int
	Roles  int
	Groups int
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
	// RemoveTenantClaims removes the claims tenantID holds by its own
	// per-tenant index entries, never by a scan of every identity in the
	// deployment (go-qrdb#1787). It is idempotent and resumable: a re-issued
	// delete finishes what a failed pass left, and a pass over a tenant with
	// no entries left does nothing.
	RemoveTenantClaims(ctx context.Context, tenantID string) error
}

// TeardownAuditor records a completed tenant teardown. It is called after
// the teardown committed, with what the teardown removed, by every pass
// over the deletion until the deletion record is marked audited.
//
// It appends tenant_deleted to each of its trails once per deletion id.
// The ledger is the deletion's durable per-trail delivery state: a trail
// is appended to only by the pass holding its claim, so passes on several
// nodes over one shared store, and a retry after one trail failed, never
// append to a trail twice and never skip one. pending names the trails that
// do not yet hold the event because another pass holds their claim; it is
// empty once every trail holds the event.
type TeardownAuditor interface {
	AuditTenantDeleted(ctx context.Context, deletion TenantDeletion, ledger TrailLedger) (pending []string, err error)
}

// TenantDeletion is one completed delete, as its tenant_deleted event
// records it: the deleted tenant, the caller that issued the delete, and
// the tenant's users and roles counted before anything was destroyed.
type TenantDeletion struct {
	TenantID string
	// DeletionID identifies the deletion: it is minted once, with the
	// deletion record, and every delivery of the event carries it. The
	// auditor appends no second event with an id it already holds.
	DeletionID  string
	Actor       string
	ActorTenant string
	Users       int
	Roles       int
	// NotCounted, when set, is why Users and Roles were not counted
	// (IdentitiesNotCountedSealed); the counts are then zero.
	NotCounted string
}

// IdentitiesNotCountedSealed is TenantDeletion.NotCounted for a tenant whose
// home was sealed or uninitialized at the delete: the delete never reads
// it, and destroys it unread with the users and roles it holds.
const IdentitiesNotCountedSealed = "sealed"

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
	id, err := newDeletionID()
	if err != nil {
		return nil, &IdentityReleaseError{TenantID: tenantID, Err: err}
	}
	rec := &DeletionRecord{ID: id}
	if ident := auth.IdentityFromContext(ctx); ident != nil {
		rec.Actor = ident.Subject
		rec.ActorTenant = ident.TenantID
	}
	if t.counter != nil {
		n, err := t.counter.CountTenantIdentities(ctx, tenantID)
		switch {
		case errors.Is(err, ErrTenantSealed):
			// A sealed or uninitialized home is not read: the teardown
			// destroys it unread, with the users and roles it holds.
			rec.NotCounted = IdentitiesNotCountedSealed
		case err != nil:
			return nil, &IdentityReleaseError{TenantID: tenantID, Err: err}
		default:
			rec.Users, rec.Roles = n.Users, n.Roles
		}
	}
	ts.Deletion = rec
	return ts, nil
}

// newDeletionID returns a random 128-bit deletion id, hex-encoded.
func newDeletionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (t *teardownSeams) releaseIdentities(ctx context.Context, tenantID string) error {
	if t.identities == nil {
		return nil
	}
	if err := t.identities.RemoveTenantClaims(ctx, tenantID); err != nil {
		return &IdentityReleaseError{TenantID: tenantID, Err: err}
	}
	return nil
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
	ledger, err := newTombstoneLedger(store, tenantID)
	if err != nil {
		return err
	}
	// Deliver, then mark: a crash between the two leaves every trail
	// marked delivered in the ledger, so the re-issued delete appends
	// nothing and only marks; marking first would lose the event.
	// Overlapping passes, on this node or another over the same store, all
	// read the one record written by the fence and claim each trail on it,
	// so each trail is appended to once.
	pending, err := t.deleteAuditor.AuditTenantDeleted(ctx, TenantDeletion{
		TenantID:    tenantID,
		DeletionID:  rec.ID,
		Actor:       rec.Actor,
		ActorTenant: rec.ActorTenant,
		Users:       rec.Users,
		Roles:       rec.Roles,
		NotCounted:  rec.NotCounted,
	}, ledger)
	if err != nil {
		return &TenantDeletedAuditError{TenantID: tenantID, Err: err}
	}
	if len(pending) > 0 {
		// Another pass holds a trail's claim. It may have crashed before
		// appending, and nothing else retries the delivery, so the delete
		// is not reported done: the caller retries, and a retry after the
		// claim's lease takes the trail over.
		return &TenantDeletedAuditPendingError{TenantID: tenantID, Trails: pending, RetryAfter: AuditPendingRetryAfter}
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
			// A retired tombstone is only written by a guarded write
			// (putDeletionTombstone); a plain put could undo another
			// pass's ledger.
			return ErrTombstoneStoreNotAtomic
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

// ErrTenantDeletedAuditPending is what a *TenantDeletedAuditPendingError
// matches with errors.Is.
var ErrTenantDeletedAuditPending = errors.New("tenant: tenant_deleted audit delivery pending")

// AuditPendingRetryAfter is the TenantDeletedAuditPendingError.RetryAfter a
// delete reports: about one delivery by the pass holding the trail.
const AuditPendingRetryAfter = 5 * time.Second

// TenantDeletedAuditPendingError is a DeleteTenant whose teardown committed
// but whose tenant_deleted event not every audit trail holds yet, because
// another pass holds the claim on those trails. The delete is retryable: a
// re-issued delete finds the record unaudited and delivers what is missing,
// taking over a claim whose holder crashed once its lease has run out.
type TenantDeletedAuditPendingError struct {
	TenantID string
	// Trails names the destinations whose delivery is pending.
	Trails []string
	// RetryAfter is how long a caller should wait before it retries.
	RetryAfter time.Duration
}

func (e *TenantDeletedAuditPendingError) Error() string {
	return "tenant: tenant_deleted for " + e.TenantID + " awaits delivery to audit trail(s) " +
		strings.Join(e.Trails, ", ") + "; retry"
}

// Is reports ErrTenantDeletedAuditPending.
func (e *TenantDeletedAuditPendingError) Is(target error) bool {
	return target == ErrTenantDeletedAuditPending
}

// RemoveTenantClaims deletes every claim the tenant holds, of every kind, by
// the tenant's own per-tenant entries: it lists
// "__sys:identity_idx/by-tenant/{tenant}/" and reads only the claims those
// entries name, so its cost is the tenant's own identities, not every
// identity in the deployment. Record writes a claim and its entry in one
// guarded batch, and a refused create takes both back in one, so no claim
// written on this layout exists without its entry. Claims written before the
// entry existed have none and are not found (there is no backfill).
//
// For each entry, the claim it names is deleted guarded on the token read
// from it, and only while that token is the tenant's: a claim another tenant
// took on the id since is left alone. The entry is deleted after its claim,
// so a pass that stops between the two leaves the entry, and a re-issued
// delete finds it again. Claims and entries already gone are not an error.
//
// The entries are enumerated with List, which returns every key under the
// prefix, not with Scan, which the state machine backends cap (10,000 by
// default): a capped pass would report success with claims left. Each
// entry's token is then read with Get, which returns a read fault, where a
// prefix scan may skip a key it could not read; any read fault fails the
// release, so a delete never reports a tenant's claims gone while one
// survives. A tenant id that is not a valid id (a slash-bearing id names a
// prefix inside another tenant's entries) is refused before any key is built.
func (i *kvIdentityIndex) RemoveTenantClaims(ctx context.Context, tenantID string) error {
	if tenantID == "" || !takesTenantEntry(tenantID) {
		return nil
	}
	if err := i.checkEntryTenant(tenantID, false); err != nil {
		return &IdentityIndexError{Op: "release", Err: err}
	}
	store, err := i.store(ctx)
	if err != nil {
		return &IdentityIndexError{Op: "release", Err: err}
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return &IdentityIndexError{Op: "release", Err: ErrIdentityStoreNotAtomic}
	}
	// Move the tenant's fence BEFORE listing its entries (go-qrdb#1786). A
	// create that read the fence earlier holds a guard this write breaks, so
	// its batch is refused rather than committing a claim and an entry after
	// the listing below; a create that reads it later finds the tombstone,
	// written before this teardown began. The fence is never deleted, and a
	// resumed teardown writing another nonce is harmless. An isolated tenant
	// takes no claim and gets no fence (fencesTeardown).
	fence, err := i.fencesTeardown(ctx, tenantID)
	if err != nil {
		return &IdentityIndexError{Op: "release", Err: err}
	}
	if fence {
		if err := writeFence(ctx, store, tenantID); err != nil {
			return &IdentityIndexError{Op: "release", Err: err}
		}
	}
	prefix := identityTenantEntriesPrefix(tenantID)
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return &IdentityIndexError{Op: "release", Err: err}
	}
	for _, entry := range keys {
		if !strings.HasPrefix(entry, prefix) {
			// Fail closed: a key outside the prefix names no claim this
			// pass can find, and skipping it could report success with the
			// tenant's claims left.
			return &IdentityIndexError{Op: "release", Err: &unexpectedEntryKeyError{Key: entry, Prefix: prefix}}
		}
		stored, err := store.Get(ctx, entry)
		if err != nil {
			return &IdentityIndexError{Op: "release", ID: strings.TrimPrefix(entry, prefix), Err: err}
		}
		if len(stored) == 0 {
			// Gone since the listing: a concurrent release took it.
			continue
		}
		token := string(stored)
		// The entry key's tail is the claim's "{kind}/{id}".
		kindID := strings.TrimPrefix(entry, prefix)
		claim := identityIndexKeyPrefix + kindID
		value, held, err := i.holder(ctx, store, claim)
		if err != nil {
			return &IdentityIndexError{Op: "release", ID: kindID, Err: err}
		}
		if held && tenantFromClaimToken(value) == tenantID {
			if _, err := atomicStore.CompareAndDelete(ctx, claim, []byte(value)); err != nil {
				return &IdentityIndexError{Op: "release", ID: kindID, Err: err}
			}
		}
		if _, err := atomicStore.CompareAndDelete(ctx, entry, []byte(token)); err != nil {
			return &IdentityIndexError{Op: "release", ID: kindID, Err: err}
		}
	}
	return nil
}

// fencesTeardown reports whether tenantID's teardown writes its identity
// fence. A tenant whose tombstone records an isolated type (barrier, volume,
// raft) takes no claim: Record resolves it to its home store and writes
// nothing to the index, so no create holds a guard on its fence, and a fence
// written for it would be a permanent key naming it in the system shard,
// which isolation keeps it out of (docs/plans/1783.md, Codex round 2 on
// #2075). The tombstone outlives the metadata record, so a resumed delete
// reads the same answer. A tenant whose isolation is unknown here (no
// tombstone reader, no tombstone, or one predating the field, which reads as
// prefix) is fenced: fencing is the safe direction.
func (i *kvIdentityIndex) fencesTeardown(ctx context.Context, tenantID string) (bool, error) {
	src, ok := i.live.(tombstoneIsolation)
	if !ok {
		return true, nil
	}
	isolation, present, err := src.tombstonedIsolation(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return !present || !IAMBehindTenantBarrier(isolation), nil
}

// tombstoneIsolation reads the isolation type a tenant's tombstone records.
// Both tenant services implement it beside tombstoneLookup.
type tombstoneIsolation interface {
	tombstonedIsolation(ctx context.Context, tenantID string) (IsolationType, bool, error)
}

// placementFencer moves a tenant's identity fence when an update takes the
// tenant off a placement that claims identities. The identity index
// implements it beside IdentityReleaser.
type placementFencer interface {
	fencePlacementChange(ctx context.Context, tenantID string) error
}

var _ placementFencer = (*kvIdentityIndex)(nil)

// fencePlacementChange moves tenantID's identity fence through the wired
// releaser, when it can fence; an unwired releaser has no claims to fence.
func (t *teardownSeams) fencePlacementChange(ctx context.Context, tenantID string) error {
	f, ok := t.identities.(placementFencer)
	if !ok {
		return nil
	}
	return f.fencePlacementChange(ctx, tenantID)
}

// fencePlacementChange writes a fresh nonce in tenantID's teardown fence
// after an update committed a move from a placement that takes identity
// claims (prefix) to one that takes none (an isolated type). Record checks
// the placement before and after it reads the fence, so a create that still
// saw the old placement read the fence before this write, and its batch,
// guarded on the old value, is refused. Without it a later teardown, which
// reads the isolated tombstone and writes no fence (fencesTeardown), would
// leave that batch able to commit a claim and an entry after its listing
// (Codex round 5 on #2075). The tenant held entries in the system shard
// while it was on prefix, so the fence key adds no new trace of it there.
func (i *kvIdentityIndex) fencePlacementChange(ctx context.Context, tenantID string) error {
	if tenantID == "" || !takesTenantEntry(tenantID) {
		return nil
	}
	if err := i.checkEntryTenant(tenantID, false); err != nil {
		return &IdentityIndexError{Op: "placement_fence", Err: err}
	}
	store, err := i.store(ctx)
	if err != nil {
		return &IdentityIndexError{Op: "placement_fence", Err: err}
	}
	if err := writeFence(ctx, store, tenantID); err != nil {
		return &IdentityIndexError{Op: "placement_fence", Err: err}
	}
	return nil
}

var (
	_ tombstoneIsolation = (*TenantService)(nil)
	_ tombstoneIsolation = (*kvTenantService)(nil)
)

// tombstonedIsolation returns the isolation type tenantID's tombstone
// records, and whether one exists.
func (s *TenantService) tombstonedIsolation(ctx context.Context, tenantID string) (IsolationType, bool, error) {
	ts, present, err := readTombstone(ctx, s.store.Get, tenantID)
	return ts.IsolationType, present, err
}

// tombstonedIsolation returns the isolation type tenantID's tombstone
// records, and whether one exists.
func (s *kvTenantService) tombstonedIsolation(ctx context.Context, tenantID string) (IsolationType, bool, error) {
	ts, present, err := readTombstone(ctx, s.store.Get, tenantID)
	return ts.IsolationType, present, err
}

// unexpectedEntryKeyError reports a listed per-tenant entry key outside the
// prefix it was listed under.
type unexpectedEntryKeyError struct {
	Key    string
	Prefix string
}

func (e *unexpectedEntryKeyError) Error() string {
	return "tenant: listed identity entry " + e.Key + " is outside " + e.Prefix
}

// auditTeardown is the TeardownAuditor over an audit sink. It delivers to
// each of the sink's destinations (audit.Destinations) on its own: an
// aggregate's Emit fails when any child fails after the others appended,
// and its Query answers from the first child holding anything, so neither
// says which trail still lacks the event.
type auditTeardown struct {
	// trails are the sink's destinations, keyed by their stable id.
	trails map[string]audit.AuditLogger
	// ids are the destinations' ids in sink order.
	ids []string
}

// NewTeardownAuditor returns a TeardownAuditor that appends one
// AuditActionTenantDeleted event per deletion to each destination of sink.
// A nil sink, or one with no destination, returns nil, which DeleteTenant
// treats as no auditor.
func NewTeardownAuditor(sink audit.AuditLogger) TeardownAuditor {
	trails := audit.Destinations(sink)
	if len(trails) == 0 {
		return nil
	}
	ids := audit.DestinationIDs(trails)
	byID := make(map[string]audit.AuditLogger, len(trails))
	for i, id := range ids {
		byID[id] = trails[i]
	}
	return &auditTeardown{trails: byID, ids: ids}
}

// errNoTrailLedger refuses a delivery without a ledger: without the durable
// per-trail claim, an overlapping pass or a retry could append twice.
var errNoTrailLedger = errors.New("tenant: tenant_deleted delivery needs a trail ledger")

func (a *auditTeardown) AuditTenantDeleted(ctx context.Context, d TenantDeletion, ledger TrailLedger) ([]string, error) {
	if ledger == nil {
		return nil, errNoTrailLedger
	}
	// The first pass records the destination set the event is owed to;
	// every later pass, on any node and under any sink configuration,
	// delivers to that recorded set, keyed by stable destination id.
	recorded, err := ledger.RecordDestinations(ctx, a.ids)
	if err != nil {
		return nil, err
	}
	ev := tenantDeletedEvent(d)
	var pending []string
	var errs []error
	// Every trail is tried even when an earlier one fails, so one failing
	// destination never holds the others back; the failed trail's claim is
	// released and the re-issued delete delivers to it alone.
	for _, id := range recorded {
		var busy bool
		var err error
		if trail, ok := a.trails[id]; ok {
			busy, err = deliverToTrail(ctx, id, trail, d, ev, ledger)
		} else {
			busy, err = unconfiguredTrail(ctx, id, ledger)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("audit trail %s: %w", id, err))
		}
		if busy {
			pending = append(pending, id)
		}
	}
	return pending, errors.Join(errs...)
}

// ErrAuditTrailNotConfigured is a destination the deletion's tenant_deleted
// is recorded as owed to that this node's audit sink does not carry. The
// record stays unaudited until a pass that carries the destination
// delivers to it.
var ErrAuditTrailNotConfigured = errors.New("tenant: audit trail recorded for the deletion is not configured on this node")

// unconfiguredTrail answers for a recorded destination this pass cannot
// deliver to: nothing to do once it holds the event, pending while another
// pass delivers it, and ErrAuditTrailNotConfigured otherwise.
func unconfiguredTrail(ctx context.Context, id string, ledger TrailLedger) (busy bool, err error) {
	claim, err := ledger.ClaimTrail(ctx, id)
	if err != nil {
		return false, err
	}
	switch claim {
	case TrailHeld:
		return false, nil
	case TrailBusy:
		return true, nil
	}
	return false, errors.Join(ErrAuditTrailNotConfigured, ledger.ReleaseTrail(ctx, id))
}

// deliverToTrail appends ev to one trail under the ledger's claim on it. It
// reports busy, with a nil error, when another pass holds the claim.
func deliverToTrail(ctx context.Context, name string, trail audit.AuditLogger, d TenantDeletion, ev audit.AuditEvent, ledger TrailLedger) (busy bool, err error) {
	claim, err := ledger.ClaimTrail(ctx, name)
	if err != nil {
		return false, err
	}
	switch claim {
	case TrailHeld:
		return false, nil
	case TrailBusy:
		return true, nil
	}
	// An expired claim holder must not append after a takeover. A trail
	// that can dedupe by deletion_id under its own lock goes straight to
	// EmitOnce: it reports an event it already holds only once that event
	// is durable, which a query of the trail cannot confirm. Any other
	// trail is checked with a query -- a pass that appended and then lost
	// its mark left the event in a trail that answers queries -- and then
	// fenced by re-checking the claim in the ledger right before the
	// append.
	if once, ok := trail.(audit.OnceEmitter); ok {
		_, err = once.EmitOnce(ctx, ev, "deletion_id")
	} else {
		var held bool
		held, err = holds(ctx, trail, d)
		if err == nil && !held {
			var fence TrailClaim
			fence, err = ledger.FenceTrail(ctx, name)
			switch {
			case err != nil:
			case fence == TrailHeld:
				return false, nil
			case fence == TrailBusy:
				return true, nil
			default:
				err = trail.Emit(ctx, ev)
			}
		}
	}
	if err != nil {
		return false, errors.Join(err, ledger.ReleaseTrail(ctx, name))
	}
	if err := ledger.TrailDelivered(ctx, name); err != nil {
		return false, err
	}
	return false, nil
}

// tenantDeletedEvent is the tenant_deleted event of d.
func tenantDeletedEvent(d TenantDeletion) audit.AuditEvent {
	attrs := map[string]any{
		"tenant_id":    d.TenantID,
		"deletion_id":  d.DeletionID,
		"actor_tenant": d.ActorTenant,
	}
	if d.NotCounted != "" {
		attrs["identities_not_counted"] = d.NotCounted
	} else {
		attrs["users_removed"] = d.Users
		attrs["roles_removed"] = d.Roles
	}
	// The platform (system tenant) trail: the deleted tenant's own record
	// is gone by now, so an entitlement lookup keyed on it would fall back
	// to the defaults and a tenant entitled to a replicated trail would
	// lose the event. The deleted tenant is the Resource and an attribute.
	return audit.AuditEvent{
		Actor:      d.Actor,
		TenantID:   tenantid.System,
		Resource:   "tenant:" + d.TenantID,
		Action:     AuditActionTenantDeleted,
		Outcome:    audit.OutcomeSuccess,
		Attributes: attrs,
	}
}

// holds reports whether trail already holds tenant_deleted for d's
// deletion id. A trail that answers no queries (a log sink) holds nothing.
func holds(ctx context.Context, trail audit.AuditLogger, d TenantDeletion) (bool, error) {
	if d.DeletionID == "" {
		return false, nil
	}
	f := audit.Filter{
		TenantID: tenantid.System,
		Resource: "tenant:" + d.TenantID,
		Action:   AuditActionTenantDeleted,
		Limit:    1000,
	}
	for {
		page, err := trail.Query(ctx, f)
		if err != nil {
			return false, err
		}
		if page == nil {
			return false, nil
		}
		for _, ev := range page.Events {
			if id, _ := ev.Attributes["deletion_id"].(string); id == d.DeletionID {
				return true, nil
			}
		}
		if page.Next == "" || page.Next == f.Cursor {
			return false, nil
		}
		f.Cursor = page.Next
	}
}
