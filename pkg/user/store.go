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

package user

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/factorrecord"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// keyPrefixPrimary is the prefix for user primary records keyed by ID.
	keyPrefixPrimary = tenant.UserRecordPrefix

	// keyPrefixTenant is the prefix for the tenant-to-user index.
	keyPrefixTenant = "__sys:users/tenant/"

	// keyPrefixUsername is the prefix for the username secondary index.
	keyPrefixUsername = "__sys:user_idx/username/"

	// keyPrefixEmail is the prefix for the email secondary index — the
	// canonical login-key index. Tenant-scoped, exactly like username.
	keyPrefixEmail = "__sys:user_idx/email/"

	// keyPrefixCertThumbprint is the prefix for the mTLS SPKI-thumbprint
	// secondary index (thumbprint -> user ID).
	keyPrefixCertThumbprint = "__sys:user_idx/cert_spki/"

	// keyPrefixReap is the prefix for the pending-user reaper's durable reap
	// markers (id -> reapMarker). ClaimExpiredPending writes one before it
	// claims the record, and the delete removes it only after the primary
	// record and the identity claim are gone, so the reaper still finds an
	// account whose delete stopped part way, after the indexes it lists by
	// were removed (ListExpiryClaims).
	keyPrefixReap = "__sys:user_reap/"

	// keySystemSentinel is the single fixed key that names whichever user, if
	// any, holds System: true. CreateUser and PromoteToSystemUser both claim
	// it atomically (PutIfAbsent) before a record is ever written or flipped
	// with the flag set, so the store can never hold more than one such
	// record at a time -- enforcing in the store what the type's own name
	// promises ("the cluster-wide bootstrap admin", singular), independent of
	// which in-process caller asks (go-qrdb#106 review).
	keySystemSentinel = "__sys:users/system_sentinel"

	// defaultPageSize is used when ListUsersRequest.PageSize is zero.
	defaultPageSize = 100

	// compensationTimeout bounds index rollback after a failed update. The
	// rollback deliberately outlives the request's own context (see UpdateUser),
	// so it needs a deadline of its own: without one a wedged store would hang a
	// caller that has already given up.
	compensationTimeout = 5 * time.Second

	// reconcileTimeout bounds reconcileAmbiguousCreate's read-back after a
	// PutAllIfAllUnchanged call whose outcome is unknown. Same reasoning as
	// compensationTimeout: the read-back deliberately outlives the request's
	// own context (a done ctx is the common reason the outcome went
	// unknown in the first place), so it needs a deadline of its own. It is
	// also the default RETRY window: cmd/qrdbd's boot-time stores read via
	// StaleRead (local applied state, not linearizable ReadIndex), so a
	// proposal that committed but lost its response may not be locally
	// visible for a brief window while apply catches up — see
	// reconcileAmbiguousCreate's doc.
	reconcileTimeout = 5 * time.Second

	// defaultReconcilePollInterval is the default spacing between
	// reconcileAmbiguousCreate's retries. Short relative to reconcileTimeout:
	// a real local-apply catch-up is expected to resolve in single-digit
	// milliseconds, so this trades a few wasted reads for not adding
	// meaningful latency to the (rare) ambiguous-outcome path.
	defaultReconcilePollInterval = 10 * time.Millisecond
)

// Compile-time interface check.
var _ UserServicer = (*kvUserStore)(nil)

// kvUserStore implements UserServicer backed by a KVStore with secondary
// indexes for tenant listing and username uniqueness.
//
// User IDs are uint64 Snowflake values assigned at creation time from an
// injected dao.IDGenerator. The ID is encoded as a fixed-width 8-byte
// big-endian value everywhere it appears in a KEY so the lexical key order
// the KVStore scans in is also the numeric ID order; the same 8-byte
// big-endian encoding is stored as index VALUES (decoded with
// binary.BigEndian.Uint64).
//
// Key schema:
//
//	__sys:users/id/{be8(userID)}                          -> User JSON
//	__sys:users/tenant/{tenantID}/{be8(userID)}           -> be8(userID)
//	__sys:user_idx/username/{tenantID}/{username}         -> be8(userID)
//	__sys:user_idx/email/{tenantID}/{email}               -> be8(userID)
//	__sys:user_idx/cert_spki/{thumbprint}                 -> be8(userID)
//
// One index does NOT live here: the system-plane identity index that maps a
// user id to the tenant holding it. That entry is cross-tenant by nature and
// belongs in the system tenant's identity namespace, so it is written
// through an injected tenant.IdentityIndex (see WithIdentityIndex) rather
// than into this store — a tenant's own store must not be able to write
// outside its tenant. It is still maintained by the same functions that
// maintain the keys above, which is what keeps it in step with them.
type kvUserStore struct {
	store          kvstore.KVStore
	idgen          dao.IDGenerator
	quotaChecker   quota.Checker        // optional; nil skips quota enforcement
	quota          quotaReserver        // set by WithQuota; nil meters no account
	audit          audit.AuditLogger    // optional; nil disables audit emission
	identity       tenant.IdentityIndex // optional; nil skips identity-index maintenance
	atomicIdentity bool                 // set by WithAtomicIdentity; see that option's doc

	// requireAdminBinding is set by WithBootstrapAdminBindingRequired: no
	// change may leave the bootstrap admin unable to log in by certificate.
	requireAdminBinding bool

	// logger receives the store's operational warnings. Nil means
	// slog.Default(); see WithLogger.
	logger *slog.Logger

	// knownMethod is the permitted-method vocabulary a policy is validated
	// against when written (WithAuthMethodVocabulary). nil means the built-in
	// tokens only.
	knownMethod func(method string) bool

	// reconcilePollInterval/reconcileWindow bound reconcileAmbiguousCreate's
	// retry loop. Zero means "use the production default"; see that
	// function's doc and WithReconcilePolling for why a test overrides them.
	reconcilePollInterval time.Duration
	reconcileWindow       time.Duration

	// pendingTTLGate, set by WithPendingTTLGate, reports whether the
	// pending-user TTL is active cluster-wide. nil means it is.
	pendingTTLGate func() error
}

// WithPendingTTLGate installs the activation check for the pending-user TTL
// (featuregate.PendingUserTTL). A binary that predates it decodes a user
// record without PendingExpiresAt and ExpiryClaim and drops them on its next
// update, so while active returns an error (feature.NotActiveError) a create
// that asks for a TTL is refused with it and the pending-user reaper does
// not sweep (PendingTTLGated). nil, the default, leaves the TTL active: a
// standalone node is its own whole cluster.
func WithPendingTTLGate(active func() error) Option {
	return func(s *kvUserStore) {
		s.pendingTTLGate = active
	}
}

// PendingTTLGated is implemented by a user service whose pending-user TTL
// waits on a cluster-wide activation (WithPendingTTLGate). PendingTTLActive
// returns nil once the TTL is active, and the activation error until then.
type PendingTTLGated interface {
	PendingTTLActive() error
}

// PendingTTLActive implements PendingTTLGated.
func (s *kvUserStore) PendingTTLActive() error {
	if s.pendingTTLGate == nil {
		return nil
	}
	return s.pendingTTLGate()
}

// NewStore creates a new KVStore-backed UserServicer. The provided kvstore
// and ID generator must not be nil. The ID generator is the coordination-free
// source of uint64 user identifiers (a dao.SnowflakeGenerator seeded with the
// node's Raft ReplicaID); there is no default because a node-unique seed is
// required to keep IDs globally unique across a cluster.
//
// Refuses construction — rather than silently degrading — when
// WithAtomicIdentity is set without WithIdentityIndex, or over a store that
// does not implement kvstore.GuardedBatchKVStore. See pkg/role's NewStore
// for the identical reasoning: both are caller configuration errors fixed
// at construction, not runtime conditions to defer.
func NewStore(store kvstore.KVStore, idgen dao.IDGenerator, opts ...Option) (UserServicer, error) {
	if store == nil {
		return nil, &StoreError{Op: "new", Detail: "kvstore must not be nil"}
	}
	if idgen == nil {
		return nil, &StoreError{Op: "new", Detail: "id generator must not be nil"}
	}
	s := &kvUserStore{store: store, idgen: idgen}
	for _, opt := range opts {
		opt(s)
	}
	if s.atomicIdentity {
		if s.identity == nil {
			return nil, &StoreError{Op: "new", Detail: "WithAtomicIdentity requires WithIdentityIndex"}
		}
		// A multi-guard capable store is required, not merely a
		// GuardedBatchKVStore: createUserAtomic guards the identity claim,
		// the username index, and (when present) the email index together,
		// which a single-guard store cannot honour for every request shape.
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

// WithLogger sets the logger the store writes its operational warnings to --
// today, the bootstrap admin's near-expiry warning under
// WithBootstrapAdminBindingRequired. A nil logger means slog.Default().
func WithLogger(logger *slog.Logger) Option {
	return func(s *kvUserStore) {
		s.logger = logger
	}
}

// log returns the store's logger, slog.Default() when none was set.
func (s *kvUserStore) log() *slog.Logger {
	if s.logger == nil {
		return slog.Default()
	}
	return s.logger
}

// quotaReserver takes and gives back units of a tenant's quota. Reserve counts
// the objects held reports before the limit applies, and refuses with a
// *quota.ExceededError.
type quotaReserver interface {
	Reserve(ctx context.Context, tenantID string, resource quota.Resource, held func(context.Context) (int64, error)) error
	Release(ctx context.Context, tenantID string, resource quota.Resource)
}

// WithQuota holds every account the store creates to its tenant's user limit:
// a create reserves its slot before anything is written and gives it back when
// it fails, and a delete frees it.
func WithQuota(q quotaReserver) Option {
	return func(s *kvUserStore) {
		s.quota = q
	}
}

// reserveAccount takes one account from tenantID's user limit. A repeat of an
// existing username is reported as that conflict even at the limit, which an
// idempotent bootstrap relies on.
func (s *kvUserStore) reserveAccount(ctx context.Context, tenantID, username string) error {
	err := s.quota.Reserve(ctx, tenantID, quota.ResourceUsers, func(ctx context.Context) (int64, error) {
		var n int64
		err := s.store.Scan(ctx, keyPrefixTenant+tenantID+"/", func(string, []byte) error {
			n++
			return nil
		})
		return n, err
	})
	if _, exceeded := errors.AsType[*quota.ExceededError](err); exceeded {
		if holder, gerr := s.store.Get(ctx, usernameIndexKey(tenantID, username)); gerr == nil && holder != nil {
			return &UsernameExistsError{Username: username, TenantID: tenantID}
		}
	}
	return err
}

// WithQuotaChecker returns a new kvUserStore with the given quota.Checker
// applied. Passing nil disables quota enforcement.
func (s *kvUserStore) WithQuotaChecker(checker quota.Checker) *kvUserStore {
	s.quotaChecker = checker
	return s
}

// CreateUser creates a new user with a store-assigned Snowflake ID. It
// validates the request, checks username uniqueness within the tenant via the
// secondary index, and atomically writes the primary record plus both indexes.
func (s *kvUserStore) CreateUser(ctx context.Context, req *CreateUserRequest) (created *User, retErr error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	if req.PendingTTL > 0 {
		if err := s.PendingTTLActive(); err != nil {
			return nil, err
		}
	}
	if req.Username == "" {
		return nil, &ValidationError{Field: "username", Reason: "must not be empty"}
	}

	// The account's initial state and its permitted methods are both resolved
	// BEFORE any id is generated or any key claimed: they are pure validation of
	// the request, and a request that cannot produce a valid record must leave
	// the store completely untouched.
	initial, lerr := initialLifecycle(req)
	if lerr != nil {
		return nil, lerr
	}
	authMethods, aerr := normalizeAuthMethods(req.AuthMethods, nil, s.knownMethod)
	if aerr != nil {
		return nil, aerr
	}

	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = tenantid.System
	}

	// System is the flag that makes a record undeletable. It has no wire
	// representation on any transport request -- an ordinary caller has no
	// way to construct one -- but an in-process consumer holding a raw
	// user.UserServicer (sdk/go's embedded surface, a downstream composer's
	// adapter) calls this exact method directly, so the invariant has to be
	// enforced HERE, independent of caller identity, rather than trusted to
	// the wire boundary alone. Two checks, both cheap and both required
	// before anything is written: the flag only ever applies to the system
	// tenant, and at most one such record may ever exist.
	if req.System {
		if tenantID != tenantid.System {
			return nil, &SystemTenantRequiredError{TenantID: tenantID}
		}
	}

	if s.quotaChecker != nil {
		if err := s.quotaChecker.Check(ctx, tenantID, quota.ResourceUsers); err != nil {
			return nil, err
		}
	}

	// The id is generated FIRST because the handle claims below store it: a
	// claim must name its owner at the instant it is made, or a second caller
	// could adopt a placeholder claim as its own.
	userID := s.idgen.NextID(nil)
	idBytes := encodeID(userID)

	email := NormalizeEmail(req.Email)
	// A missing login key must be DECLARED. Without this an ordinary user could
	// be created with no entry in the index logins resolve through — succeeding,
	// and unreachable by the key the whole stack above keys on. Whitespace-only
	// input normalizes to empty and is refused identically.
	if email == "" && !req.WithoutEmailLoginKey {
		return nil, &ValidationError{
			Field:  "email",
			Reason: "must not be empty; set WithoutEmailLoginKey to create a user with no email login key",
		}
	}
	usernameKey := usernameIndexKey(tenantID, req.Username)
	emailKey := ""
	if email != "" {
		emailKey = emailIndexKey(tenantID, email)
	}

	// The bootstrap admin (System) is never refused; a later create counts it.
	if s.quota != nil && !req.System {
		if err := s.reserveAccount(ctx, tenantID, req.Username); err != nil {
			return nil, err
		}
		// Deferred first, so it runs after the rollback below.
		defer func() {
			if retErr != nil {
				s.quota.Release(ctx, tenantID, quota.ResourceUsers)
			}
		}()
	}

	if s.atomicIdentity {
		return s.createUserAtomic(ctx, req, tenantID, userID, idBytes, usernameKey, emailKey, email, initial, authMethods)
	}

	// The handle claims below WRITE index entries, so the id claim must settle
	// first: a refused id claim has to leave the store untouched, and claiming
	// handles ahead of it would leave an index entry naming a user that was
	// never created (caught by TestRoutingUserService_ARefusedClaimWritesNothing).
	// CLAIM the id before anything is written. A conflict here means the
	// Snowflake generator produced an id another tenant already holds — a
	// node-seed collision — and refusing before the first write keeps a
	// contested id from ever naming two records.
	claimToken, cerr := s.recordIdentity(ctx, userID, tenantID)
	if cerr != nil {
		return nil, &StoreError{Op: "create", Detail: "claim identity", Err: cerr}
	}

	// EVERY failure after the claim releases it, as a deferred compensation
	// on the named return so a write added later is covered by construction.
	// A user id is generated rather than chosen, so a leaked claim costs less
	// here than it does for a role — but a claim with no record still blocks
	// that id forever, and the record does not exist for DeleteUser to reach.
	// written records the keys this call actually put, in the order the
	// rollback must undo them: secondary indexes first, the primary last.
	// claimed holds the handle keys this call has reserved; written holds the
	// keys it has Put. Both are declared BEFORE the deferred rollback and
	// appended to afterwards, so a write or claim added later is covered by
	// construction rather than by remembering to undo it.
	var claimed []string
	var written []string
	defer func() {
		if retErr != nil {
			// Handle claims are released FIRST, matching the ordering rule for
			// `written`: secondary indexes go before the primary record, so an
			// interrupted rollback never leaves an index resolving to a record
			// that has already been deleted.
			failures := s.releaseClaims(ctx, claimed, idBytes)
			s.rollbackFailedCreate(ctx, written, userID, tenantID, claimToken)
			// A claim we could not give back outlives this call: the username or
			// email index still names a user id whose primary record was never
			// written, so the address is permanently unclaimable and resolves to
			// nothing. Reporting it as an ordinary create failure invites a retry
			// that comes back "already exists" forever.
			if len(failures) > 0 {
				retErr = &IndexCompensationError{
					Op:       "create",
					UserID:   userID,
					Cause:    retErr,
					Failures: failures,
				}
			}
		}
	}()

	now := time.Now().UTC()
	user := &User{
		ID:       userID,
		Username: req.Username,
		Email:    email,
		Name:     req.Name,
		TenantID: tenantID,
		RoleIDs:  req.RoleIDs,
		// Lifecycle is the canonical and only account-state field, so this
		// is the one place in this function that decides whether the account
		// can authenticate.
		//
		// Pending arrived on main in the deferred tenant-admin enrollment seam
		// (#193) while this branch was rewriting the surrounding create path to
		// atomic claims. The conflict presented as "old Get-then-Put vs new
		// claims", and resolving it by structure alone would have dropped this
		// field silently — an invited-but-not-yet-enrolled account would come
		// back ENABLED. It now folds into Lifecycle via initialLifecycle.
		Lifecycle:        initial,
		PendingExpiresAt: pendingExpiry(req, initial, now),
		System:           req.System,
		AuthMethods:      authMethods,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if user.RoleIDs == nil {
		user.RoleIDs = []string{}
	}

	data, err := json.Marshal(user)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "marshal", Err: err}
	}

	// Write the primary record FIRST, before any handle is claimed: it FENCES
	// the id (go-qrdb#2628). putPrimaryIfAbsent stores it only where no record
	// holds the id, so a create handed an id already in use is refused here
	// with nothing claimed. Claiming handles ahead of it let an existing user
	// sharing the id adopt a handle this create had claimed under that same id
	// (an update sees its own id in the index), which the refused create's
	// rollback then deleted. The record is recorded LAST in `written` so the
	// rollback removes it last, after the handle claims and the tenant index,
	// keeping it findable while its indexes are cleaned up.
	pk := primaryKey(user.ID)
	stored, err := s.putPrimaryIfAbsent(ctx, pk, data)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "put primary", Err: err}
	}
	if !stored {
		return nil, &UserIDExistsError{ID: user.ID, TenantID: tenantID}
	}
	written = append([]string{pk}, written...)

	// CLAIM both handles atomically, before the record is indexed. Claiming is what
	// makes uniqueness real under concurrency; the previous Get-then-Put let two
	// concurrent creates both observe the key absent and both proceed.
	//
	// The username claim goes FIRST, ahead of the system-sentinel claim below:
	// a repeated CreateUser for a username that already exists (the shape every
	// idempotent bootstrap re-run takes) must still be reported as
	// UsernameExistsError, not preempted by a sentinel that a PRIOR successful
	// call already claimed. Claiming the sentinel first would turn every
	// idempotent re-run of the system-user create into a hard failure instead
	// of the recognized already-exists response callers rely on.
	takenName, cerr := s.claimNewHandle(ctx, usernameKey, idBytes, &claimed)
	if cerr != nil {
		return nil, &StoreError{Op: "create", Detail: "claim username index", Err: cerr}
	}
	if takenName {
		return nil, &UsernameExistsError{Username: req.Username, TenantID: tenantID}
	}

	// The username claim just succeeded, so this is unambiguously a NEW
	// record — not a race with, and not a retry of, any existing one. Only
	// now does a second system-user attempt need to be refused.
	if req.System {
		takenSystem, serr := s.claimNewHandle(ctx, keySystemSentinel, idBytes, &claimed)
		if serr != nil {
			return nil, &StoreError{Op: "create", Detail: "claim system sentinel", Err: serr}
		}
		if takenSystem {
			return nil, &SystemUserAlreadyExistsError{ExistingID: s.existingSystemUserID(ctx)}
		}
	}

	if emailKey != "" {
		takenEmail, eerr := s.claimNewHandle(ctx, emailKey, idBytes, &claimed)
		if eerr != nil {
			return nil, &StoreError{Op: "create", Detail: "claim email index", Err: eerr}
		}
		if takenEmail {
			return nil, &EmailExistsError{Email: email, TenantID: tenantID}
		}
	}

	// Write tenant index.
	tenantKey := tenantIndexKey(tenantID, user.ID)
	if err := s.store.Put(ctx, tenantKey, idBytes); err != nil {
		return nil, &StoreError{Op: "create", Detail: "put tenant index", Err: err}
	}
	written = append([]string{tenantKey}, written...)

	// The username and email index entries are NOT written here: the atomic
	// claims above already wrote them, naming this id. Re-Putting them would be
	// harmless but misleading — it would read as though the claim were only a
	// reservation, when the claim IS the index entry. They are released by
	// releaseClaims on failure.

	s.emitAudit(ctx, "create", user.ID, map[string]any{
		"username":  user.Username,
		"email":     user.Email,
		"tenantID":  tenantID,
		"role_ids":  user.RoleIDs,
		"lifecycle": string(user.Lifecycle),
	})

	return user, nil
}

// putPrimaryIfAbsent CLAIMS a new user's primary key with its record: it is
// stored only where no record holds the id (go-qrdb#2608). A tenant whose
// records live in its home store takes no identity claim (see
// tenant.IdentityIndex.Record), so for it this is the only place an id already
// in use can be caught: two generators sharing a node seed, or any other
// repeat, would otherwise let the second create replace the first user's
// record while both creates report success.
//
// A PutIfAbsent error is an UNKNOWN outcome (kvstore.AtomicKVStore): the write
// may have committed with only its response lost. Compensating on the error
// alone would release the handles and the identity claim while the record
// survives, unindexed (go-qrdb#2628). So the key is read back, polled within
// s.reconcileWindow on a context detached from the caller's: this record's
// bytes there mean the write landed (stored, no error); another record there
// means the id was taken (not stored, no error). Nothing visible within the
// window returns the error, after a compare-and-delete of this record's bytes
// so a write that lands late does not outlive the compensation. A definite
// refusal (kvstore.ErrNotApplied) wrote nothing and is returned as is.
func (s *kvUserStore) putPrimaryIfAbsent(ctx context.Context, pk string, data []byte) (bool, error) {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, ErrStoreNotAtomic
	}
	stored, err := atomicStore.PutIfAbsent(ctx, pk, data)
	if err == nil || errors.Is(err, kvstore.ErrNotApplied) {
		return stored, err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileWindow)
	defer cancel()
	var landed bool
	if s.pollVisible(rctx, func() bool {
		v, gerr := s.store.Get(rctx, pk)
		if gerr != nil || v == nil {
			return false
		}
		landed = bytes.Equal(v, data)
		return true
	}) {
		return landed, nil
	}
	cctx, ccancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
	defer ccancel()
	_, _ = atomicStore.CompareAndDelete(cctx, pk, data)
	return false, err
}

// createUserAtomic commits the identity claim, the primary record, the
// tenant index, the username index, and — when the request has one — the
// email index as ONE guarded batch, so a leadership change anywhere in the
// sequence leaves either everything or nothing. It is reached for every
// create once the store is built WithAtomicIdentity; see that option's doc
// for why the batch must guard more than one key.
//
// The batch guards on the identity claim key (fencing a repeated generated
// id), the username index key (fencing a taken username), and the email
// index key when present (fencing a taken email) — all evaluated together by
// kvstore.MultiGuardedBatchKVStore, so no window exists between any two of
// those checks for a concurrent create to land in.
//
// On a guard failure this reads back the occupied key and returns the SAME
// typed error CreateUser has always returned for that conflict
// (UsernameExistsError, EmailExistsError) or the new UserIDExistsError for
// an id collision.
func (s *kvUserStore) createUserAtomic(ctx context.Context, req *CreateUserRequest, tenantID string, userID uint64, idBytes []byte, usernameKey, emailKey, email string, initial Lifecycle, authMethods []string) (*User, error) {
	guarded, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		// Unreachable: NewStore refuses WithAtomicIdentity construction over a
		// store that does not implement this. Defensive rather than a panic if
		// that check is ever bypassed.
		return nil, &StoreError{Op: "create", Detail: "atomic identity requires a kvstore.MultiGuardedBatchKVStore"}
	}
	claimKVs, _, err := s.identity.PrepareClaim(tenant.IdentityUser, identityID(userID), tenantID)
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

	now := time.Now().UTC()
	u := &User{
		ID:               userID,
		Username:         req.Username,
		Email:            email,
		Name:             req.Name,
		TenantID:         tenantID,
		RoleIDs:          req.RoleIDs,
		Lifecycle:        initial,
		PendingExpiresAt: pendingExpiry(req, initial, now),
		System:           req.System,
		AuthMethods:      authMethods,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if u.RoleIDs == nil {
		u.RoleIDs = []string{}
	}

	data, err := json.Marshal(u)
	if err != nil {
		return nil, &StoreError{Op: "create", Detail: "marshal", Err: err}
	}
	pk := primaryKey(u.ID)
	tk := tenantIndexKey(tenantID, u.ID)
	// The primary key is guarded with the claim: an id already holding a
	// record is refused even where no claim names it (go-qrdb#2608).
	guards := []kvstore.Guard{
		{Key: claimKVs[0].Key},
		{Key: pk},
		{Key: usernameKey},
	}
	writes := append([]kvstore.KV{}, claimKVs...)
	writes = append(writes,
		kvstore.KV{Key: usernameKey, Value: idBytes},
		kvstore.KV{Key: pk, Value: data},
		kvstore.KV{Key: tk, Value: idBytes},
	)
	if emailKey != "" {
		guards = append(guards, kvstore.Guard{Key: emailKey})
		writes = append(writes, kvstore.KV{Key: emailKey, Value: idBytes})
	}
	// A System record claims the uniqueness sentinel in the same batch, so
	// it exists exactly when the record does and a second System create
	// fails the guard instead of racing it.
	if req.System {
		guards = append(guards, kvstore.Guard{Key: keySystemSentinel})
		writes = append(writes, kvstore.KV{Key: keySystemSentinel, Value: idBytes})
	}
	guards = append(guards, fence...)

	applied, err := guarded.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		if errors.Is(err, kvstore.ErrNotApplied) {
			// A definite refusal — no leader to propose it, no transaction
			// subsystem — wrote nothing. Reconciling would only poll for a
			// write that cannot appear.
			return nil, &StoreError{Op: "create", Detail: "atomic create", Err: err}
		}
		return s.reconcileAmbiguousCreate(ctx, u, writes, err)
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
		return nil, s.diagnoseAtomicGuardFailure(ctx, req, tenantID, userID, claimKVs[0].Key, pk, usernameKey, emailKey, email)
	}

	s.emitAudit(ctx, "create", u.ID, map[string]any{
		"username":  u.Username,
		"email":     u.Email,
		"tenantID":  tenantID,
		"role_ids":  u.RoleIDs,
		"lifecycle": string(u.Lifecycle),
	})
	return u, nil
}

// diagnoseAtomicGuardFailure reads back each key createUserAtomic guarded to
// report the SAME typed conflict error CreateUser has always returned for
// that condition. PutAllIfAllUnchanged reports only that at least one guard
// did not hold, not which one, so this issues plain reads — outside the
// failed transaction, causing no new ambiguity — to find the occupied key.
//
// The identity claim is checked first: a caller-supplied or generator-repeated
// id is the condition go-qrdb#555's review added this guard for, and it is
// checked ahead of the pre-existing username/email conflicts so a fix to one
// class of collision does not change which error a caller already handling
// UsernameExistsError/EmailExistsError sees for that unrelated class.
//
// The read-back is POLLED within s.reconcileWindow, for the reason pkg/role's
// identical function gives: under cmd/qrdbd's boot-time StaleRead the losing
// node may not have applied the winner's keys yet.
func (s *kvUserStore) diagnoseAtomicGuardFailure(ctx context.Context, req *CreateUserRequest, tenantID string, userID uint64, claimKey, recordKey, usernameKey, emailKey, email string) error {
	dctx, cancel := context.WithTimeout(ctx, s.reconcileWindow)
	defer cancel()
	var occupied error
	s.pollVisible(dctx, func() bool {
		switch {
		case s.keyPresent(dctx, claimKey), s.keyPresent(dctx, recordKey):
			occupied = &UserIDExistsError{ID: userID, TenantID: tenantID}
		case s.keyPresent(dctx, usernameKey):
			occupied = &UsernameExistsError{Username: req.Username, TenantID: tenantID}
		case emailKey != "" && s.keyPresent(dctx, emailKey):
			occupied = &EmailExistsError{Email: email, TenantID: tenantID}
		case req.System && s.keyPresent(dctx, keySystemSentinel):
			occupied = &SystemUserAlreadyExistsError{ExistingID: s.existingSystemUserID(dctx)}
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
func (s *kvUserStore) keyPresent(ctx context.Context, key string) bool {
	v, err := s.store.Get(ctx, key)
	return err == nil && v != nil
}

// reconcileAmbiguousCreate handles a PutAllIfAllUnchanged error whose outcome
// is UNKNOWN per that method's own contract: the proposal may have
// committed and only the response been lost. An error marked
// kvstore.ErrNotApplied never reaches here; createUserAtomic returns it at
// once. See pkg/role's identical
// function for the full reasoning; this is its pkg/user sibling.
//
// A successful reconciliation emits the SAME create audit event the normal
// success path does: the batch committed durably either way, and skipping
// the event here would let a privileged bootstrap user exist with no audit
// trail whenever a proposal's response — not the proposal itself — was lost.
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
// the compensation contexts CreateUser's own rollback paths already use.
//
// The read-back RETRIES on s.reconcilePollInterval until s.reconcileWindow
// elapses, rather than reading once (go-qrdb#555 review, round 4): see
// pkg/role's identical reconcileAmbiguousCreate for the full reasoning —
// cmd/qrdbd's boot-time stores read via StaleRead, so a proposal that
// committed but lost its response may not be locally visible for a brief
// window while apply catches up, and a single immediate read would report a
// false failure (and skip the audit event) for a create that in fact just
// committed.
func (s *kvUserStore) reconcileAmbiguousCreate(ctx context.Context, u *User, writes []kvstore.KV, cause error) (*User, error) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileWindow)
	defer cancel()
	if !s.pollVisible(rctx, func() bool { return s.reconcileWritesMatch(rctx, writes) }) {
		return nil, &StoreError{Op: "create", Detail: "atomic create", Err: cause}
	}
	s.emitAudit(rctx, "create", u.ID, map[string]any{
		"username":       u.Username,
		"email":          u.Email,
		"tenantID":       u.TenantID,
		"role_ids":       u.RoleIDs,
		"lifecycle":      string(u.Lifecycle),
		"reconciliation": "ambiguous_response",
	})
	return u, nil
}

// pollVisible calls visible every s.reconcilePollInterval until it reports
// true or ctx is done, and reports whether it did. See pkg/role's identical
// helper: both read-backs after an atomic create read THIS node's applied
// state, which under cmd/qrdbd's boot-time StaleRead can lag the commit.
func (s *kvUserStore) pollVisible(ctx context.Context, visible func() bool) bool {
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
func (s *kvUserStore) reconcileWritesMatch(ctx context.Context, writes []kvstore.KV) bool {
	for _, w := range writes {
		got, err := s.store.Get(ctx, w.Key)
		if err != nil || !bytes.Equal(got, w.Value) {
			return false
		}
	}
	return true
}

// GetUser retrieves a user by its globally unique ID.
func (s *kvUserStore) GetUser(ctx context.Context, id uint64) (*User, error) {
	if id == 0 {
		return nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	data, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return nil, &StoreError{Op: "get", Detail: "primary lookup", Err: err}
	}
	if data == nil {
		return nil, &UserNotFoundError{ID: id}
	}

	var user User
	if err := json.Unmarshal(data, &user); err != nil {
		return nil, &StoreError{Op: "get", Detail: "unmarshal", Err: err}
	}
	return &user, nil
}

// GetUserByUsername resolves a username within a tenant via the secondary
// index, then fetches the primary record.
func (s *kvUserStore) GetUserByUsername(ctx context.Context, tenantID, username string) (*User, error) {
	if username == "" {
		return nil, &ValidationError{Field: "username", Reason: "must not be empty"}
	}
	if tenantID == "" {
		tenantID = tenantid.System
	}

	indexKey := usernameIndexKey(tenantID, username)
	idBytes, err := s.store.Get(ctx, indexKey)
	if err != nil {
		return nil, &StoreError{Op: "get_by_username", Detail: "index lookup", Err: err}
	}
	if idBytes == nil {
		return nil, &UserNotFoundError{Lookup: tenantID + "/" + username}
	}
	id, decErr := decodeID(idBytes)
	if decErr != nil {
		return nil, &StoreError{Op: "get_by_username", Detail: "decode index value", Err: decErr}
	}

	u, err := s.GetUser(ctx, id)
	if err != nil {
		return nil, err
	}

	// Same confirmation as the email path. The username is not the canonical
	// login key, but a stale entry resolving to a user who no longer holds the
	// name is wrong for the same reason, and leaving one path unguarded is how
	// the next reader concludes the guard is optional.
	if u.TenantID != tenantID || u.Username != username {
		return nil, &UserNotFoundError{Lookup: tenantID + "/" + username}
	}
	if err := s.confirmCreateCommitted(ctx, u, "get_by_username", tenantID+"/"+username); err != nil {
		return nil, err
	}
	return u, nil
}

// confirmCreateCommitted refuses a record whose create has not committed yet:
// a handle resolves to a user only once that user's tenant index entry exists.
//
// CreateUser writes the primary record FIRST, to fence the id (go-qrdb#2628),
// then claims the handles, then writes the tenant index LAST; the guarded
// create batch writes all of them at once. Between the record and the tenant
// index a create is still in flight: a later claim can still be refused (the
// system sentinel, the email) and its rollback deletes the record. A lookup
// that resolved the handle to that record would report a user that may never
// exist, and a racing create that converged on it (first boot's admin,
// go-qrdb#668) would succeed on a user its rival is about to roll back. So the
// lookup reports not found until the create is done, which is what a create
// that claims the handle before writing the record reported as well; the
// tenant index is also what ListUsers reads, so a user is visible to a lookup
// exactly when it is listed.
func (s *kvUserStore) confirmCreateCommitted(ctx context.Context, u *User, op, lookup string) error {
	v, err := s.store.Get(ctx, tenantIndexKey(u.TenantID, u.ID))
	if err != nil {
		return &StoreError{Op: op, Detail: "tenant index lookup", Err: err}
	}
	if v == nil {
		return &UserNotFoundError{Lookup: lookup}
	}
	return nil
}

// GetUserByEmail resolves an email login key within a tenant via the secondary
// index, then fetches the primary record. This is the lookup a login ceremony
// performs: the factor proves possession, this resolves what the holder may do.
//
// The tenant is required rather than derived. An email is unique within a
// tenant, not globally, so a lookup without one is ambiguous by construction —
// and answering it by scanning would let a caller reach a tenant it never named.
func (s *kvUserStore) GetUserByEmail(ctx context.Context, tenantID, email string) (*User, error) {
	normalized := NormalizeEmail(email)
	if normalized == "" {
		return nil, &ValidationError{Field: "email", Reason: "must not be empty"}
	}
	if tenantID == "" {
		tenantID = tenantid.System
	}

	idBytes, err := s.store.Get(ctx, emailIndexKey(tenantID, normalized))
	if err != nil {
		return nil, &StoreError{Op: "get_by_email", Detail: "index lookup", Err: err}
	}
	if idBytes == nil {
		return nil, &UserNotFoundError{Lookup: tenantID + "/" + normalized}
	}
	id, decErr := decodeID(idBytes)
	if decErr != nil {
		return nil, &StoreError{Op: "get_by_email", Detail: "decode index value", Err: decErr}
	}

	u, err := s.GetUser(ctx, id)
	if err != nil {
		return nil, err
	}

	// CONFIRM AGAINST THE RECORD. The index is a hint; the record is the
	// authority. A stale entry — left by a partial mutation, an unresolved
	// compensation, or a repair gap — would otherwise let a RETIRED address
	// authenticate as its former owner, which for the canonical login key is
	// the whole game. The certificate lookup has always validated its binding
	// after resolving the index; this is the same defence for the login key
	// (Codex, PR #191).
	if u.TenantID != tenantID || NormalizeEmail(u.Email) != normalized {
		return nil, &UserNotFoundError{Lookup: tenantID + "/" + normalized}
	}
	if err := s.confirmCreateCommitted(ctx, u, "get_by_email", tenantID+"/"+normalized); err != nil {
		return nil, err
	}
	return u, nil
}

// UserByCertThumbprint resolves a user by an mTLS certificate's SPKI thumbprint
// via the secondary index. This is the mTLS-auth lookup: given a presented
// client cert, compute user.ComputeSPKIThumbprint and resolve the bound user.
// Returns UserNotFoundError when no user is bound to the thumbprint.
func (s *kvUserStore) UserByCertThumbprint(ctx context.Context, thumbprint string) (*User, error) {
	if thumbprint == "" {
		return nil, &ValidationError{Field: "thumbprint", Reason: "must not be empty"}
	}
	tenantID := tenant.FromContext(ctx)
	idBytes, err := s.store.Get(ctx, certThumbprintIndexKey(tenantID, thumbprint))
	if err != nil {
		return nil, &StoreError{Op: "get_by_cert_thumbprint", Detail: "index lookup", Err: err}
	}
	if idBytes == nil {
		// Dual-read fallback: resolve via the legacy un-scoped global key so
		// deployments predating tenant-scoping keep working. The resolved
		// user's binding is still validated below, so this cannot resolve a
		// thumbprint to a user in a foreign tenant.
		idBytes, err = s.store.Get(ctx, legacyCertThumbprintIndexKey(thumbprint))
		if err != nil {
			return nil, &StoreError{Op: "get_by_cert_thumbprint", Detail: "legacy index lookup", Err: err}
		}
	}
	if idBytes == nil {
		return nil, &UserNotFoundError{Lookup: "cert_spki/" + tenantID + "/" + thumbprint}
	}
	id, decErr := decodeID(idBytes)
	if decErr != nil {
		return nil, &StoreError{Op: "get_by_cert_thumbprint", Detail: "decode index value", Err: decErr}
	}
	u, err := s.GetUser(ctx, id)
	if err != nil {
		return nil, err
	}
	// Enforce binding validity on the resolution path: the index entry may be
	// stale (the binding was removed) or the binding may have expired. Only a
	// currently-valid, non-expired binding resolves the identity — otherwise a
	// decommissioned or expired credential could be replayed.
	if !u.HasCertBinding(thumbprint) {
		return nil, &UserNotFoundError{Lookup: "cert_spki/" + thumbprint}
	}
	return u, nil
}

// certBindingMutationAttempts bounds the retry on a lost conditional commit in
// mutateCertBindings. Each attempt is a fresh read plus one compare-and-swap
// with no backoff, and a binding write that loses three consecutive races to
// other writers of the SAME record has a contention problem no retry count
// will fix. It matches lastAuthMergeAttempts for the same reasons.
const certBindingMutationAttempts = 3

// certBindingMutator computes the binding set to commit from the record as
// CURRENTLY COMMITTED. It returns the new set, whether anything changed (a
// false skips the write entirely, so a no-op cannot lose a race), and any
// refusal.
//
// It is handed the decoded record rather than just the slice because the
// enrolment mutator needs the record's tenant to check the identity index.
type certBindingMutator func(u *User) (bindings []CertBinding, changed bool, err error)

// mutateCertBindings applies mutate to a user's cert bindings and commits the
// result AGAINST THE RECORD THE MUTATOR SAW.
//
// Both binding verbs go through here, and both need it for the same reason.
// "Add T" and "remove T" are complete specifications: they say what to do to a
// set without depending on what the caller last saw it contain. What they must
// never do is commit the CALLER'S VIEW of the rest of the set, because that
// view is a snapshot and the rest of the set can move underneath it.
//
// Reading the record and then calling UpdateUser — which reads it again and
// guards on ITS read — is exactly that mistake, and it is not theoretical. An
// enrolment that read the set before a concurrent withdrawal committed would
// swap its stale set in cleanly afterwards, putting the withdrawn credential
// back on an account whose operator had been told the withdrawal succeeded
// (go-qrdb#518). Passing base straight through to updateUserAt makes that a
// LOST swap instead.
//
// A lost swap is then RETRIED rather than reported, on the same argument
// mergeLastAuth makes: there is nothing stale for the caller to reconcile,
// because re-reading and re-applying "add T" or "remove T" to the record that
// actually won is always correct. The bound is small and there is no sleep —
// re-reading is the only thing that can change the outcome.
//
// removed holds the IDs of the factors the commit deleted with their bindings.
func (s *kvUserStore) mutateCertBindings(ctx context.Context, op string, userID uint64, mutate certBindingMutator) (updated *User, removed []string, err error) {
	if _, ok := s.store.(kvstore.AtomicKVStore); !ok {
		return nil, nil, &StoreError{Op: op, Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}
	if userID == 0 {
		return nil, nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	var lastConflict error
	for attempt := 0; attempt < certBindingMutationAttempts; attempt++ {
		base, err := s.store.Get(ctx, primaryKey(userID))
		if err != nil {
			return nil, nil, &StoreError{Op: op, Detail: "primary lookup", Err: err}
		}
		if base == nil {
			return nil, nil, &UserNotFoundError{ID: userID}
		}
		existing := &User{}
		if uerr := json.Unmarshal(base, existing); uerr != nil {
			return nil, nil, &StoreError{Op: op, Detail: "unmarshal", Err: uerr}
		}

		// A record whose deletion has BEGUN accepts no binding write in either
		// direction. Enrolment is the obvious one — a certificate bound after
		// the deletion cascade swept the index is an orphan credential by
		// construction — but withdrawal is refused for the plainer reason that
		// a terminal record accepts no edits at all, and the cascade has
		// already removed the index entries a withdrawal would maintain.
		//
		// updateUserAt refuses it too; checking here as well keeps the refusal
		// a guaranteed no-op and gives it before the mutator runs.
		if existing.Lifecycle.Terminal() {
			return nil, nil, &LifecycleTransitionError{
				ID:   existing.ID,
				From: existing.Lifecycle,
				To:   existing.Lifecycle,
			}
		}

		bindings, changed, merr := mutate(existing)
		if merr != nil {
			return nil, nil, merr
		}
		if !changed {
			return existing, nil, nil
		}

		// updateUserAt judges the bootstrap-admin guard against base, the same
		// record this mutator saw, and refreshes the admin's deadline metric
		// once the change commits.
		updated, removed, uerr := s.commitUpdate(ctx, &UpdateUserRequest{ID: userID, CertBindings: bindings}, base)
		if uerr == nil {
			return updated, removed, nil
		}
		var lost *ConcurrentUpdateError
		if !errors.As(uerr, &lost) {
			return nil, nil, uerr
		}
		lastConflict = uerr
	}

	// Exhausted the bound. Report the conflict rather than pretending: an
	// operator withdrawing a compromised key must never read a success that
	// did not happen.
	return nil, nil, lastConflict
}

// AddCertBinding binds an mTLS certificate's SPKI thumbprint to the user and
// refreshes the secondary index so UserByCertThumbprint resolves it. A
// notAfterUnix > 0 sets the binding's expiry; otherwise the binding never
// expires. The commit that writes the binding also writes the account's mtls
// factor for the key, with the same expiry; another account's or a revoked
// factor under the key refuses both with *auth.FactorAlreadyExistsError.
// Returns the updated user.
func (s *kvUserStore) AddCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*User, error) {
	if thumbprint == "" {
		return nil, &ValidationError{Field: "thumbprint", Reason: "must not be empty"}
	}
	// Only canonical SPKI thumbprints (base64url of 32 bytes) may be stored, so
	// the identity index cannot be polluted with arbitrary or non-canonical
	// strings that a canonical-encoding lookup would never match.
	if !IsValidSPKIThumbprint(thumbprint) {
		return nil, &ValidationError{Field: "thumbprint", Reason: "must be a base64url-encoded SHA-256 SPKI thumbprint"}
	}
	// A binding that has already expired can never authenticate, so enrolling
	// one is always a mistake. It is also not harmless: AddCertBinding
	// de-duplicates by thumbprint, so re-binding a LIVE key with a past expiry
	// silently withdraws it -- a withdrawal that would bypass everything
	// RemoveCertBinding reports.
	if notAfterUnix > 0 {
		if notAfter := time.Unix(notAfterUnix, 0).UTC(); !time.Now().Before(notAfter) {
			return nil, &CertBindingExpiredError{Thumbprint: thumbprint, NotAfter: notAfter}
		}
	}

	updated, _, err := s.mutateCertBindings(ctx, "add_cert_binding", userID, func(u *User) ([]CertBinding, bool, error) {
		// A thumbprint resolves to exactly one identity within a tenant. Reject
		// binding a thumbprint that is already bound to a different user in the
		// same tenant — silently overwriting it would let a caller hijack
		// another user's mTLS identity. The index is tenant-scoped, so the
		// conflict check is performed under the user's own tenant.
		existingID, err := s.store.Get(ctx, certThumbprintIndexKey(u.TenantID, thumbprint))
		if err != nil {
			return nil, false, &StoreError{Op: "add_cert_binding", Detail: "index lookup", Err: err}
		}
		if existingID != nil {
			boundID, decErr := decodeID(existingID)
			if decErr != nil {
				return nil, false, &StoreError{Op: "add_cert_binding", Detail: "decode index value", Err: decErr}
			}
			if boundID != userID {
				return nil, false, &CertBindingConflictError{
					Thumbprint:   thumbprint,
					BoundUserID:  boundID,
					TargetUserID: userID,
				}
			}
		}
		b := CertBinding{Thumbprint: thumbprint, Kind: CertBindingSPKIThumbprint}
		if notAfterUnix > 0 {
			b.NotAfter = time.Unix(notAfterUnix, 0).UTC()
		}
		// Already bound with identical fields: report no change instead of
		// re-committing the same bytes. This is the difference between a
		// genuinely idempotent retry and one that merely LOOKS idempotent --
		// without it, every loser of a concurrent first-boot race (an N-node
		// genesis cluster, each binding the identical shared admin
		// certificate to the identical admin user, go-qrdb flaky-cluster
		// incident) still re-attempts a CAS write on every retry instead of
		// recognizing the winner's commit, so the retry budget is consumed by
		// a race that re-occurs on every attempt rather than resolving after
		// one.
		for _, existing := range u.CertBindings {
			if existing.Thumbprint == b.Thumbprint && existing.Kind == b.Kind && existing.NotAfter.Equal(b.NotAfter) {
				// No write means updateUserAt never runs its own
				// IsBootstrapAdmin(existing) branch, so the bootstrap
				// admin's expiry posture is refreshed here instead --
				// same observability a real commit would have produced,
				// without the write.
				s.observeBootstrapAdmin(u)
				return u.CertBindings, false, nil
			}
		}
		// u is a local decode of the committed record; mutating it writes
		// nothing. AddCertBinding de-duplicates by thumbprint, so re-binding an
		// existing thumbprint refreshes its expiry rather than doubling it.
		u.AddCertBinding(b)
		return u.CertBindings, true, nil
	})
	if err != nil {
		return nil, err
	}

	s.emitAudit(ctx, "add_cert_binding", userID, map[string]any{
		"username":   updated.Username,
		"tenantID":   updated.TenantID,
		"thumbprint": thumbprint,
		"expires":    notAfterUnix > 0,
	})
	return updated, nil
}

// RemoveCertBinding withdraws the binding for thumbprint from the user: the
// record entry goes, the tenant-scoped SPKI index entry goes, and the legacy
// un-scoped entry goes with it, so neither lookup path resolves the key and a
// certificate issued for it no longer authenticates as this account. The
// account's mtls factor for the key goes in the same commit, whatever its
// state, even when it is the account's last factor.
//
// It is the counterpart of AddCertBinding and the only way to unenroll a key.
// Certificate revocation is a DIFFERENT operation on a different object:
// revocation refuses a certificate, while a binding is over the
// SubjectPublicKeyInfo and outlives every certificate issued for that key. The
// two are deliberately not coupled — a revocation performed for routine
// rotation must not silently unenroll the key it is rotating.
//
// REMOVING THE LAST BINDING WIDENS THE ACCOUNT. An empty binding set states no
// restriction, so the account returns to admitting any certificate whose CN and
// OU name it (see pkg/auth/middleware.checkCertBinding). That is a real posture
// change, which is why it is audited with last_binding_removed rather than
// being left to be discovered. (That is the "enrolled" posture. Under
// "required" an account with no live binding cannot log in at all, and a store
// built WithBootstrapAdminBindingRequired refuses to leave the bootstrap admin
// in that state.)
//
// It deliberately does NOT validate the thumbprint's shape. IsValidSPKIThumbprint
// is a write-side gate added after the field existed, so a record written before
// it can hold a non-canonical string; refusing to withdraw one would make
// exactly the entries that gate exists to keep out the only entries nobody can
// remove.
func (s *kvUserStore) RemoveCertBinding(ctx context.Context, userID uint64, thumbprint string) (*User, error) {
	if thumbprint == "" {
		return nil, &ValidationError{Field: "thumbprint", Reason: "must not be empty"}
	}

	updated, removed, err := s.mutateCertBindings(ctx, "remove_cert_binding", userID, func(u *User) ([]CertBinding, bool, error) {
		next := make([]CertBinding, 0, len(u.CertBindings))
		found := false
		for _, b := range u.CertBindings {
			if b.Thumbprint == thumbprint {
				found = true
				continue
			}
			next = append(next, b)
		}
		if !found {
			// A withdrawal that removed nothing REPORTS it. Succeeding
			// vacuously would read as "the key is withdrawn" to an operator who
			// mistyped the thumbprint, while the real binding stays live.
			return nil, false, &CertBindingNotFoundError{UserID: u.ID, Thumbprint: thumbprint}
		}
		// Under "required" the bootstrap admin keeps at least one live
		// binding. updateUserAt enforces it against the record this mutator
		// saw, so two concurrent withdrawals of the admin's last two keys
		// cannot both pass: the loser re-reads and is refused.
		return next, true, nil
	})
	if err != nil {
		return nil, err
	}

	s.emitAudit(ctx, "remove_cert_binding", userID, map[string]any{
		"username":             updated.Username,
		"tenantID":             updated.TenantID,
		"thumbprint":           thumbprint,
		"bindings_remaining":   len(updated.CertBindings),
		"last_binding_removed": len(updated.CertBindings) == 0,
		"removed_factor_ids":   removed,
	})
	return updated, nil
}

// UpdateUser applies partial updates to an existing user. An empty
// Username means no change; a nil RoleIDs means no change. If the
// username changes, uniqueness is re-validated and the secondary index
// is updated atomically.
//
// It reads the record and then commits against THAT read (see updateUserAt).
// A caller that computed its request from a record it read itself — the
// cert-binding verbs do — must call updateUserAt with the bytes it read
// instead, or the write is guarded against a version it never saw.
func (s *kvUserStore) UpdateUser(ctx context.Context, req *UpdateUserRequest) (*User, error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	if req.ID == 0 {
		return nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	// A request whose ONLY mutation is LastAuth is a different kind of write
	// from every other update, and takes a different path.
	//
	// It is a high-water-mark MERGE, not a replacement: the value it commits is
	// max(stored, requested), which makes it commutative and therefore safe to
	// retry. Every other field is a replacement, where a lost race means the
	// caller's view was stale and only the caller can decide what to do about
	// it — which is why UpdateUser reports ConcurrentUpdateError rather than
	// retrying on its own.
	//
	// Handling it here matters because of WHO writes it. LastAuth is written on
	// the login path, once per successful authentication, while the ordinary
	// update path is where an administrator edits roles or an address. Sending
	// the login through the general path made a login's timestamp lost whenever
	// an admin happened to be editing the same account — and worse, silently
	// below the true high-water mark, because the loser computed its max against
	// a base the winner had already replaced (Codex, PR #196). It also drags a
	// login through the whole secondary-index machinery to move one timestamp.
	if lastAuthOnly(req) {
		return s.mergeLastAuth(ctx, req.ID, req.LastAuth.UTC())
	}

	// Read the record's RAW bytes, not just the decoded value: they are the
	// version this update commits against. Two concurrent updates of the SAME
	// user would otherwise both read it, both claim distinct new handles, both
	// delete the shared old one, and both write the primary — leaving the loser's
	// handle as a live alias resolving to a user whose canonical value is
	// different, and reserved against every future account (Codex, PR #191).
	base, err := s.store.Get(ctx, primaryKey(req.ID))
	if err != nil {
		return nil, &StoreError{Op: "update", Detail: "primary lookup", Err: err}
	}
	if base == nil {
		return nil, &UserNotFoundError{ID: req.ID}
	}
	return s.updateUserAt(ctx, req, base)
}

// updateUserAt applies req to the record held in base and COMMITS AGAINST IT.
//
// base is the exact primary-record bytes the caller computed req from, and
// splitting it out of UpdateUser is what lets a caller that read the record
// itself keep the read and the commit on one version. Re-reading here instead
// would reopen the window between the caller's read and this one: a request
// derived from a stale snapshot would then swap cleanly over whatever landed
// in between, silently reinstating the state the caller had seen. On
// CertBindings that is not an abstract lost update — it resurrects a
// credential a concurrent withdrawal had just removed (go-qrdb#518).
//
// req.ID must equal the record encoded in base; UpdateUser and the
// cert-binding verbs are the only callers and both read base by that id.
func (s *kvUserStore) updateUserAt(ctx context.Context, req *UpdateUserRequest, base []byte) (*User, error) {
	updated, _, err := s.commitUpdate(ctx, req, base)
	return updated, err
}

// commitUpdate is updateUserAt, returning also the ID of each mtls factor the
// commit deleted with its certificate binding.
func (s *kvUserStore) commitUpdate(ctx context.Context, req *UpdateUserRequest, base []byte) (updated *User, removed []string, retErr error) {
	// The identity sets are validated FIRST, before any index key is claimed or
	// released. They are pure functions of the request, so a request that
	// cannot produce a valid record must be refused while the store is still
	// unwritten.
	//
	// Deferring them into the apply block below would have left the refusal
	// dependent on the compensation path — and compensation is best-effort by
	// construction (it is itself a write that can fail, and reports
	// IndexCompensationError when it does). Trading a guaranteed no-op for a
	// probable undo is a bad trade when the check costs nothing.
	existing := &User{}
	if uerr := json.Unmarshal(base, existing); uerr != nil {
		return nil, nil, &StoreError{Op: "update", Detail: "unmarshal", Err: uerr}
	}
	// The record as committed, before this request touches it. The fields
	// below are replaced rather than edited in place, so a shallow copy stays
	// the committed view.
	prior := *existing

	// Still before any write. The stored policy is the keep-set: an entry it
	// already holds may stay even if the vocabulary no longer knows it.
	authMethods, aerr := normalizeAuthMethods(req.AuthMethods, existing.AuthMethods, s.knownMethod)
	if aerr != nil {
		return nil, nil, aerr
	}

	// Role bindings depend on the record's tenant, so they are checked here,
	// once it is decoded, and still before the first index mutation.
	roleBindings, rberr := NormalizeRoleBindings(existing.ID, existing.TenantID, req.RoleBindings)
	if rberr != nil {
		return nil, nil, rberr
	}

	// The lifecycle transition is checked here, immediately after the decode and
	// still before the first index mutation, so a refused transition is also a
	// guaranteed no-op. It is validated against the state as COMMITTED — the
	// bytes this update conditionally swaps against — so a concurrent transition
	// that beat us here loses that swap rather than having this one layered on
	// top of a state it never saw.
	//
	// `existing` is a local decode: mutating it now writes nothing. Nothing is
	// persisted until the CompareAndSwap at the end of this function.
	lifecycleChanged := false
	if req.Lifecycle != "" {
		before := existing.Lifecycle
		if lerr := applyLifecycle(existing, req.Lifecycle); lerr != nil {
			return nil, nil, lerr
		}
		lifecycleChanged = existing.Lifecycle != before
	}

	// A record whose deletion has BEGUN accepts no edits. Refusing only the
	// lifecycle transition was not enough: every other field stayed writable, so
	// a caller could still rename a deleting account, replace its roles, or bind
	// a certificate to it — and a credential bound after the deletion sweep is
	// exactly the orphan the marker exists to prevent.
	//
	// Re-asserting the state the record already holds is still permitted (it is
	// how a partially completed deletion is retried); anything that would CHANGE
	// the record is not.
	if existing.Lifecycle.Terminal() && !onlyReassertsLifecycle(req) {
		return nil, nil, &LifecycleTransitionError{
			ID:   existing.ID,
			From: existing.Lifecycle,
			To:   existing.Lifecycle,
		}
	}

	// The bootstrap-admin guard, judged on the whole resulting record rather
	// than per verb: a lifecycle move, a rename, a method-policy change and a
	// binding change all arrive here, whichever entry point sent them. Like
	// the checks above it runs before the first index mutation, and against
	// prior -- the base of the swap below -- so it cannot be raced.
	if s.requireAdminBinding {
		next := *existing
		if req.Username != "" {
			next.Username = req.Username
		}
		if req.AuthMethods != nil {
			next.AuthMethods = authMethods
		}
		if req.CertBindings != nil {
			next.CertBindings = req.CertBindings
		}
		if gerr := s.guardBootstrapAdmin(&prior, &next); gerr != nil {
			return nil, nil, gerr
		}
	}

	// The caller's guard, judged the same way and for the same reason: against
	// prior, the base of the swap below, so the decision is bound to the
	// version this write commits over (UpdateUserRequest.Guard).
	if req.Guard != nil {
		next := *existing
		if req.RoleIDs != nil {
			next.RoleIDs = req.RoleIDs
		}
		if req.GroupIDs != nil {
			next.GroupIDs = req.GroupIDs
		}
		if req.pendingGroupIDs != nil {
			next.PendingGroupIDs = req.pendingGroupIDs
		}
		if req.RoleBindings != nil {
			next.RoleBindings = roleBindings
		}
		if req.Attributes != nil {
			next.Attributes = req.Attributes
		}
		if gerr := req.Guard(&prior, &next); gerr != nil {
			return nil, nil, gerr
		}
	}

	// The mtls factors follow the bindings, and are planned here because every
	// refusal the plan can return must come before the first index mutation.
	factors, ferr := s.planBindingFactors(ctx, &prior, req.CertBindings)
	if ferr != nil {
		return nil, nil, ferr
	}

	idBytes := encodeID(existing.ID)

	// A handle change rewrites a SECONDARY INDEX BEFORE the primary record is
	// written. If the primary Put then fails, the index has already moved: the
	// retired handle no longer resolves, the new one resolves to a record whose
	// own field still holds the old value, and the new handle stays locked
	// against a future create. On the email index that is the canonical LOGIN
	// key, so the account becomes unreachable.
	//
	// Reordering does not fix it. Writing the primary first would leave a retry
	// reading a record that already carries the new handle, concluding nothing
	// changed, and never repairing the index — a silent permanent inconsistency
	// in place of a loud transient one.
	//
	// So the index mutations are COMPENSATED, the way CreateUser compensates its
	// writes: each records how to undo itself, and any failure after it — including
	// one added below later — runs the undo in reverse order. Compensation is
	// best-effort by nature (it is itself a write that can fail), which is why the
	// primary record is the last thing written: until it lands, the record still
	// describes the handles the indexes point at.
	// Compensation must NOT inherit the failed request's context. The most
	// common reason the primary write fails is that ctx was canceled or its
	// deadline expired — and undo calls made on that same ctx fail immediately,
	// so the rollback provably does not run in exactly the case that needs it.
	// context.WithoutCancel keeps the values (tenant, auth, tracing) that the
	// store's own reads depend on while dropping the cancellation, under its own
	// bounded deadline so cleanup cannot hang a caller that has already left.
	//
	// Cleanup failures are REPORTED, not swallowed. If an undo fails the store is
	// left inconsistent on the canonical login key, and a caller told only
	// "update failed" would have no way to know the account may be unreachable.
	//
	// There are two undo kinds, and on a LOST update BOTH are reconciled against
	// the record the winner committed. Neither is unconditionally safe:
	//
	//   claimedKeys  — index entries THIS call inserted. Giving one back was
	//                  documented here as "always correct on failure: nobody else
	//                  can be relying on it". That premise is FALSE for two
	//                  concurrent updates of the SAME user: both write the same
	//                  id bytes, so a winner that adds the same handle finds our
	//                  entry already present and already its own, adopts it, and
	//                  registers no claim of its own. Releasing it then deleted
	//                  an index entry the winner's committed record depends on —
	//                  reproducibly leaving a live mTLS credential resolving to
	//                  no user at all.
	//   releasedKeys — index entries THIS call removed. Putting one back is
	//                  correct only when the winner still relies on it; if the
	//                  winner legitimately retired that handle and committed its
	//                  own, restoring it recreates the loser's alias — the very
	//                  defect the conditional commit exists to prevent, arriving
	//                  through the rollback instead (caught by
	//                  TestUpdateUser_ConcurrentUpdatesOfOneUserLeaveOneHandle).
	//
	// So the rule is one rule, applied to both: KEEP what the winner needs, undo
	// what it does not. Both are held as keys rather than closures because that
	// question can only be asked of a key.
	var claimedKeys []string
	var releasedKeys []string
	defer func() {
		if retErr == nil {
			return
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		defer cancel()

		// An UNKNOWN commit outcome stands compensation down entirely: we cannot
		// tell whether the record adopted the new handles, and either undo is
		// wrong in one of the two possible worlds.
		var unknown *CommitOutcomeUnknownError
		if errors.As(retErr, &unknown) {
			return
		}

		// Which released handles to put back depends on WHY this failed.
		//
		// A definite failure means nothing changed, so every release is undone.
		//
		// A LOST update is the subtle case, and a blanket skip was wrong. It
		// assumed the winner had retired the same handles we did — true only if
		// the winner changed them too. If A moves the email while B changes only
		// the display name, B's committed record still carries the OLD email;
		// skipping the restore then leaves an enabled account that
		// GetUserByEmail can no longer resolve. A login-availability defect
		// inside ordinary concurrent use (Codex, PR #191).
		//
		// So a lost update RECONCILES: it reads the committed record and puts
		// back exactly those handles the winner still relies on, leaving the
		// ones the winner genuinely retired alone.
		var failures []error

		// A definite failure changed nothing, so every undo applies: give back
		// what we claimed, put back what we released.
		release := claimedKeys
		restore := releasedKeys

		var lost *ConcurrentUpdateError
		if errors.As(retErr, &lost) && len(claimedKeys)+len(releasedKeys) > 0 {
			needed, cerr := s.handlesTheWinnerNeeds(cctx, req.ID)
			switch {
			case cerr != nil:
				// Undecidable. Restoring blindly is how a lost race to a DELETE
				// recreates indexes for a record that is gone; releasing blindly
				// is how it deletes one the winner is using. Touch NOTHING and
				// report — an untouched index is inspectable, a half-reconciled
				// one is not.
				release, restore = nil, nil
				failures = append(failures, cerr)
			default:
				release = excluding(claimedKeys, needed)
				restore = intersecting(releasedKeys, needed)
			}
		}

		for i := len(release) - 1; i >= 0; i-- {
			if _, err := s.releaseHandle(cctx, release[i], idBytes); err != nil {
				failures = append(failures, err)
			}
		}
		for i := len(restore) - 1; i >= 0; i-- {
			if err := s.restoreHandle(cctx, restore[i], idBytes); err != nil {
				failures = append(failures, err)
			}
		}
		if len(failures) > 0 {
			retErr = &IndexCompensationError{
				Op:       "update",
				UserID:   req.ID,
				Cause:    retErr,
				Failures: failures,
			}
		}
	}()

	usernameChanged := req.Username != "" && req.Username != existing.Username

	if usernameChanged {
		// CLAIM the new handle before releasing the old one. Claim-then-release
		// is the order that matters: a Get-then-Put check let two concurrent
		// updates both see the key absent and both take it, and releasing first
		// would leave the account reachable by neither handle if the claim then
		// failed.
		newKey := usernameIndexKey(existing.TenantID, req.Username)
		holder, cerr := s.claimOrHolder(ctx, newKey, idBytes)
		if cerr != nil {
			return nil, nil, &StoreError{Op: "update", Detail: "claim username index", Err: cerr}
		}
		// A key already held by THIS user is not a duplicate. Two updates
		// racing the same user to the same new handle both find it taken by
		// their own id; reporting "someone else owns this" is simply false,
		// and permanent from the caller's point of view. Fall through and let
		// the conditional commit decide which one wins — registering no
		// release, because this call did not insert it (the cert path in this
		// same function already worked this way).
		_, other, oerr := heldByOther(holder, existing.ID)
		switch {
		case oerr != nil:
			return nil, nil, &StoreError{Op: "update", Detail: "read username index owner", Err: oerr}
		case other:
			return nil, nil, &UsernameExistsError{Username: req.Username, TenantID: existing.TenantID}
		case holder == nil:
			claimedKeys = append(claimedKeys, newKey)
		}

		// Release the old handle only once the new one is held.
		oldKey := usernameIndexKey(existing.TenantID, existing.Username)
		// GUARDED. This record's view of the old handle can be stale: another
		// update may have moved it away and a third account legitimately claimed
		// it. An unconditional Delete then evicts that owner, and this call goes
		// on to lose its CAS anyway — so the eviction is pure collateral damage.
		removed, err := s.releaseHandle(ctx, oldKey, idBytes)
		if err != nil {
			return nil, nil, &StoreError{Op: "update", Detail: "delete old username index", Err: err}
		}
		if removed {
			releasedKeys = append(releasedKeys, oldKey)
		}

		existing.Username = req.Username
	}

	// Move the email index when the login key changes. Uniqueness is
	// re-validated first: an unchecked rewrite would let a second user take an
	// address already in use and silently repoint the index that logins resolve
	// through — i.e. take over the other account's ceremony.
	newEmail := NormalizeEmail(req.Email)
	emailChanged := newEmail != "" && newEmail != existing.Email
	if emailChanged {
		// Claim then release, as above. This is the canonical login key, so a
		// racy check here is the most damaging version of the bug: the loser of
		// a concurrent claim stays enabled with a login key resolving to another
		// account.
		newKey := emailIndexKey(existing.TenantID, newEmail)
		holder, cerr := s.claimOrHolder(ctx, newKey, idBytes)
		if cerr != nil {
			return nil, nil, &StoreError{Op: "update", Detail: "claim email index", Err: cerr}
		}
		// Self-owned is not a duplicate — see the username branch above.
		_, other, oerr := heldByOther(holder, existing.ID)
		switch {
		case oerr != nil:
			return nil, nil, &StoreError{Op: "update", Detail: "read email index owner", Err: oerr}
		case other:
			return nil, nil, &EmailExistsError{Email: newEmail, TenantID: existing.TenantID}
		case holder == nil:
			claimedKeys = append(claimedKeys, newKey)
		}

		if existing.Email != "" {
			oldKey := emailIndexKey(existing.TenantID, existing.Email)
			// Guarded, for the reason on the username release above — and it
			// matters more here, because this is the login key.
			removed, err := s.releaseHandle(ctx, oldKey, idBytes)
			if err != nil {
				return nil, nil, &StoreError{Op: "update", Detail: "delete old email index", Err: err}
			}
			if removed {
				releasedKeys = append(releasedKeys, oldKey)
			}
		}

		existing.Email = newEmail
	}

	if req.Name != "" {
		existing.Name = req.Name
	}

	if req.RoleIDs != nil {
		existing.RoleIDs = req.RoleIDs
	}
	if req.GroupIDs != nil {
		existing.GroupIDs = req.GroupIDs
	}
	if req.pendingGroupIDs != nil {
		existing.PendingGroupIDs = req.pendingGroupIDs
	}
	if req.RoleBindings != nil {
		existing.RoleBindings = roleBindings
	}
	if req.Attributes != nil {
		existing.Attributes = req.Attributes
	}
	if req.AuthMethods != nil {
		existing.AuthMethods = authMethods
	}
	if req.LastAuth != nil {
		// FORWARD ONLY. A login is recorded after the ceremony completes, so two
		// logins that overlap in flight can be written out of order — and an
		// account whose last-seen time moves backwards misleads exactly the
		// people who read it: an operator auditing dormant accounts, an
		// idle-expiry policy deciding what to reap. Ignoring the older value is
		// not a lost write, it is the correct merge for a high-water mark.
		at := req.LastAuth.UTC()
		if existing.LastAuth == nil || at.After(*existing.LastAuth) {
			existing.LastAuth = &at
		}
	}

	if req.CertBindings != nil {
		// DIFF the key sets before touching the index.
		//
		// Releasing everything and re-claiming everything looks symmetrical and
		// is not: for a binding that is being KEPT, the old and new keys are the
		// same key, so it is released and then claimed. On a failed commit the
		// rollback runs the restore first — which finds the key present and
		// reports it reclaimed — and the release then deletes it. Net effect: a
		// failed no-op or purely additive cert update silently removes a still
		// valid mTLS credential from the index while the record still lists it
		// (Codex, PR #191).
		//
		// So retained keys are left alone. Only removed keys are released, and
		// only genuinely new keys are claimed, which makes the rollback
		// unambiguous because no key appears in both lists.
		retained := make(map[string]bool, len(req.CertBindings))
		for _, b := range req.CertBindings {
			retained[certThumbprintIndexKey(existing.TenantID, b.Thumbprint)] = true
		}
		held := make(map[string]bool, len(existing.CertBindings))
		for _, b := range existing.CertBindings {
			held[certThumbprintIndexKey(existing.TenantID, b.Thumbprint)] = true
		}

		for _, b := range existing.CertBindings {
			scoped := certThumbprintIndexKey(existing.TenantID, b.Thumbprint)
			if retained[scoped] {
				continue // kept: leave the index entry exactly as it is
			}
			removed, err := s.releaseHandle(ctx, scoped, idBytes)
			if err != nil {
				return nil, nil, &StoreError{Op: "update", Detail: "delete old cert index", Err: err}
			}
			if removed {
				releasedKeys = append(releasedKeys, scoped)
			}
		}

		// The legacy un-scoped entry is only ever cleared, never claimed, so it
		// cannot collide with itself the way the scoped key did. Clearing it for
		// every binding is what migrates a deployment off the global key.
		for _, b := range existing.CertBindings {
			legacy := legacyCertThumbprintIndexKey(b.Thumbprint)
			removed, err := s.releaseHandle(ctx, legacy, idBytes)
			if err != nil {
				return nil, nil, &StoreError{Op: "update", Detail: "delete legacy cert index", Err: err}
			}
			// Only when THIS call removed it. After migration the legacy key is
			// normally absent, and recording it here would have the rollback
			// create one that never existed.
			if removed {
				releasedKeys = append(releasedKeys, legacy)
			}
		}

		existing.CertBindings = req.CertBindings

		for _, b := range req.CertBindings {
			key := certThumbprintIndexKey(existing.TenantID, b.Thumbprint)
			// NO SKIP on the claim side, deliberately. `held` records that the
			// BINDING existed, not that its scoped index entry does — and the
			// legacy loop below clears the un-scoped key for every existing
			// binding. A user reachable only through the legacy key therefore
			// lost its only lookup entry on an update that KEPT the binding,
			// locking it out of mTLS while the record still listed the
			// certificate (Codex, PR #191).
			//
			// Claiming unconditionally is safe and is what performs the
			// migration: an entry already ours reports taken with our own id and
			// registers no release (we did not insert it), while an absent one
			// is created here. The set diff still applies on the RELEASE side,
			// which is where release-then-reclaim actually caused harm.
			// A thumbprint is an authentication credential: claim it, so two
			// users cannot both take one because each read it as absent.
			holder, cerr := s.claimOrHolder(ctx, key, idBytes)
			if cerr != nil {
				return nil, nil, &StoreError{Op: "update", Detail: "claim cert index", Err: cerr}
			}
			if holder != nil {
				boundID, other, oerr := heldByOther(holder, existing.ID)
				if oerr != nil {
					return nil, nil, &StoreError{Op: "update", Detail: "read cert index owner", Err: oerr}
				}
				if other {
					return nil, nil, &CertBindingConflictError{
						Thumbprint:   b.Thumbprint,
						BoundUserID:  boundID,
						TargetUserID: existing.ID,
					}
				}
				// Already present and already OURS — this call did not insert
				// it, so it must not undo it.
				//
				// Registering a release here made a losing update delete a
				// WINNING one's credential: two concurrent updates adding the
				// same binding to the same user both end up holding the key,
				// the second is told "taken, and it is yours", and its
				// compensation CompareAndDeletes successfully because both use
				// the same id bytes. The record then carries a binding with no
				// index entry, so a freshly committed mTLS credential cannot
				// authenticate (Codex, PR #191).
				//
				// Compensation may only undo what this invocation actually did.
				continue
			}
			claimedKeys = append(claimedKeys, key)
		}
	}

	existing.UpdatedAt = time.Now().UTC()

	data, err := json.Marshal(existing)
	if err != nil {
		return nil, nil, &StoreError{Op: "update", Detail: "marshal", Err: err}
	}

	// COMMIT conditionally on the version this call read. Losing the swap means
	// another update committed first; the deferred compensation then releases the
	// handles this call claimed, so the loser leaves nothing behind. An
	// unconditional Put here is what let both racers keep their claimed indexes.
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, nil, &StoreError{Op: "update", Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}
	var swapped bool
	var serr error
	if factors == nil {
		swapped, serr = atomicStore.CompareAndSwap(ctx, primaryKey(existing.ID), base, data)
	} else {
		// One batch, so the record never lists a binding whose factor is
		// missing or the reverse. A factor guard that fails refuses the batch
		// and is a lost swap like any other.
		swapped, serr = factors.commit(ctx, kvstore.Guard{Key: primaryKey(existing.ID), Value: base}, kvstore.KV{Key: primaryKey(existing.ID), Value: data})
	}
	switch {
	case serr != nil:
		// AMBIGUOUS, not failed. CompareAndSwap's contract says a non-nil error
		// means the outcome is UNKNOWN — the swap may have committed and only
		// the reply been lost. Compensating blindly is a coin flip on which half
		// of the record to corrupt: if the commit DID land, undoing the index
		// moves leaves the login key resolving to the old address while the
		// record carries the new one.
		//
		// Guessing is avoidable, so we do not guess: read the record back and
		// let it say which world we are in. The read is detached from ctx for
		// the usual reason — the likeliest cause of the failure is that ctx
		// ended, and a read on it would fail too.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		actual, rerr := s.store.Get(rctx, primaryKey(existing.ID))
		rcancel()
		switch {
		case rerr != nil:
			// Genuinely undecidable. Compensation stands down; the residue — a
			// handle claimed by a record that may not have adopted it — is
			// reconcilable, whereas a reverted commit is data loss.
			return nil, nil, &CommitOutcomeUnknownError{ID: existing.ID, Err: serr}
		case bytes.Equal(actual, data):
			// It landed. The indexes already match, so this is the success it
			// was — and it FALLS THROUGH to the audit path below rather than
			// returning here. Returning early meant a mutation that actually
			// committed produced no audit record, precisely during a backend
			// failure: a security-relevant gap opened by the very branch that
			// made this case succeed (Codex, PR #191).
		case bytes.Equal(actual, base):
			// It did not land, and nothing else has moved: a definite failure,
			// so the full compensation is correct and safe.
			return nil, nil, &StoreError{Op: "update", Detail: "put primary", Err: serr}
		default:
			// Someone else committed. Release only what we claimed; the winner
			// owns the handles it retired.
			return nil, nil, &ConcurrentUpdateError{ID: existing.ID}
		}
	case !swapped:
		return nil, nil, &ConcurrentUpdateError{ID: existing.ID}
	}
	if factors != nil {
		removed = factors.removedIDs()
	}

	s.emitAudit(ctx, "update", existing.ID, map[string]any{
		"username":          existing.Username,
		"email":             existing.Email,
		"tenantID":          existing.TenantID,
		"email_changed":     emailChanged,
		"username_changed":  usernameChanged,
		"roles_changed":     req.RoleIDs != nil,
		"role_ids":          existing.RoleIDs,
		"lifecycle":         string(existing.Lifecycle),
		"lifecycle_changed": lifecycleChanged,
	})

	// The bootstrap admin's deadline metric follows every committed change to
	// the admin, not only the boot check, so an operator who enrols a
	// replacement -- or withdraws a key -- sees the new deadline at once. A
	// rename away from the admin (possible only under "enrolled") leaves no
	// admin to measure.
	switch {
	case IsBootstrapAdmin(existing):
		s.observeBootstrapAdmin(existing)
	case IsBootstrapAdmin(&prior):
		s.observeBootstrapAdmin(nil)
	}

	return existing, removed, nil
}

// bindingFactors is the factor side of a certificate-binding write and the
// store that commits it together with the user record.
type bindingFactors struct {
	store kvstore.MultiGuardedBatchKVStore
	plan  *factorrecord.BindingsPlan
}

// commit applies the user record's guard and write and the plan's in one batch.
func (b *bindingFactors) commit(ctx context.Context, guard kvstore.Guard, write kvstore.KV) (bool, error) {
	return b.store.PutAllIfAllUnchanged(ctx,
		append([]kvstore.Guard{guard}, b.plan.Guards...),
		append([]kvstore.KV{write}, b.plan.Writes...))
}

// removedIDs returns the ID of each factor the plan deletes.
func (b *bindingFactors) removedIDs() []string {
	ids := make([]string, 0, len(b.plan.Removed))
	for _, f := range b.plan.Removed {
		ids = append(ids, f.ID)
	}
	return ids
}

// planBindingFactors plans the mtls factors for a write of next over the
// bindings of prior, the committed record. It returns nil when next is nil or
// no factor is concerned. A store that cannot commit the plan in one batch with
// the user record refuses the write: a binding without its factor cannot sign
// in, and a factor without its binding must not.
func (s *kvUserStore) planBindingFactors(ctx context.Context, prior *User, next []CertBinding) (*bindingFactors, error) {
	if next == nil {
		return nil, nil
	}
	now := time.Now().UTC()
	ensure, withdraw := bindingFactorChanges(prior.CertBindings, next, now)
	if len(ensure)+len(withdraw) == 0 {
		return nil, nil
	}
	plan, err := factorrecord.PlanMTLSBindings(ctx, s.store, prior.ID, ensure, withdraw, now)
	switch {
	case errors.Is(err, auth.ErrFactorAlreadyExists):
		if cerr := s.certBindingConflict(ctx, prior, ensure); cerr != nil {
			return nil, cerr
		}
		return nil, err
	case errors.Is(err, factorrecord.ErrSetSealed):
		return nil, err
	case err != nil:
		return nil, &StoreError{Op: "update", Detail: "plan mtls factors", Err: err}
	case plan == nil:
		return nil, nil
	}
	guarded, ok := s.store.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return nil, &StoreError{Op: "update", Detail: "a certificate binding requires a kvstore.MultiGuardedBatchKVStore"}
	}
	return &bindingFactors{store: guarded, plan: plan}, nil
}

// certBindingConflict reports a binding that another account of u's tenant
// already holds: the caller then learns whose binding it is, which the refused
// factor alone does not say. It returns nil when the index names no such account.
func (s *kvUserStore) certBindingConflict(ctx context.Context, u *User, bindings []factorrecord.MTLSBinding) error {
	for _, b := range bindings {
		holder, err := s.store.Get(ctx, certThumbprintIndexKey(u.TenantID, b.Thumbprint))
		if err != nil {
			return &StoreError{Op: "update", Detail: "read cert index", Err: err}
		}
		if holder == nil {
			continue
		}
		boundID, other, err := heldByOther(holder, u.ID)
		if err != nil {
			return &StoreError{Op: "update", Detail: "read cert index owner", Err: err}
		}
		if other {
			return &CertBindingConflictError{Thumbprint: b.Thumbprint, BoundUserID: boundID, TargetUserID: u.ID}
		}
	}
	return nil
}

// bindingFactorChanges compares the bindings of a record with the ones about to
// replace them. ensure holds each live binding that is new or changed; withdraw
// holds each thumbprint that is dropped or whose binding has expired at now. An
// unchanged live binding is in neither.
func bindingFactorChanges(prior, next []CertBinding, now time.Time) (ensure []factorrecord.MTLSBinding, withdraw []string) {
	held, before := bindingsByKey(prior)
	order, after := bindingsByKey(next)
	for _, thumbprint := range order {
		b := after[thumbprint]
		was, kept := before[thumbprint]
		switch {
		case b.IsExpired(now):
			withdraw = append(withdraw, thumbprint)
		case !kept || was.Kind != b.Kind || !was.NotAfter.Equal(b.NotAfter):
			ensure = append(ensure, factorrecord.MTLSBinding{Thumbprint: thumbprint, NotAfter: b.NotAfter})
		}
	}
	for _, thumbprint := range held {
		if _, kept := after[thumbprint]; !kept {
			withdraw = append(withdraw, thumbprint)
		}
	}
	return ensure, withdraw
}

// bindingsByKey indexes the bindings that name a key by thumbprint, and lists
// the thumbprints in the order they first appear. Of several entries for one
// thumbprint it keeps the one that lasts longest, the one HasCertBinding admits
// the key by. A thumbprint in any but the canonical encoding matches no key.
func bindingsByKey(bindings []CertBinding) (order []string, byKey map[string]CertBinding) {
	byKey = make(map[string]CertBinding, len(bindings))
	for _, b := range bindings {
		digest, err := base64.RawURLEncoding.DecodeString(b.Thumbprint)
		if err != nil || len(digest) != spkiThumbprintLen || base64.RawURLEncoding.EncodeToString(digest) != b.Thumbprint {
			continue
		}
		held, dup := byKey[b.Thumbprint]
		if !dup {
			order = append(order, b.Thumbprint)
		} else if held.NotAfter.IsZero() || (!b.NotAfter.IsZero() && !b.NotAfter.After(held.NotAfter)) {
			continue
		}
		byKey[b.Thumbprint] = b
	}
	return order, byKey
}

// DeleteUser removes a user by ID. System users cannot be deleted.
func (s *kvUserStore) DeleteUser(ctx context.Context, id uint64) error {
	_, err := s.deleteUser(ctx, id, nil)
	return err
}

// ClaimExpiredPending claims an expired pending account for the reaper: it
// marks the record LifecycleDeleting, conditionally on the version it read,
// and records the expiry it acted on in ExpiryClaim. The claim is durable,
// so a reaper that stops between the claim and the delete (a failed factor
// purge, a crash, a leadership change) leaves an account every later sweep
// finds and resumes. From the claim on the account cannot authenticate, be
// activated or have a factor enrolled: LifecycleDeleting is terminal.
//
// The claim also writes a reap marker (keyPrefixReap) BEFORE it marks the
// record. The delete removes the tenant index first and releases the
// identity claim last, so a delete that stops in between leaves an account
// ListUsers no longer returns; the marker is how the reaper still finds it
// (ListExpiryClaims). It is removed only once the primary record and the
// identity claim are both gone.
//
// An account already claimed is returned unchanged, its marker re-asserted.
// One whose primary record is gone while its marker remains -- a delete
// interrupted after the primary delete -- is returned from the marker, so
// the reaper goes on to DeleteExpiredPending, which finishes it. Any other
// account -- one activated before the claim lands included, since the claim
// commits only against the pending version it read -- is refused with
// *AccountNotPendingError, and its marker, if an interrupted claim left one,
// is dropped.
func (s *kvUserStore) ClaimExpiredPending(ctx context.Context, id uint64, now time.Time) (*User, error) {
	if id == 0 {
		return nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}
	base, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return nil, &StoreError{Op: "claim_expired_pending", Detail: "primary lookup", Err: err}
	}
	if base == nil {
		marker, merr := s.readReapMarker(ctx, id)
		if merr != nil {
			return nil, merr
		}
		if marker == nil {
			return nil, &UserNotFoundError{ID: id}
		}
		return marker.user(), nil
	}
	existing := &User{}
	if uerr := json.Unmarshal(base, existing); uerr != nil {
		return nil, &StoreError{Op: "claim_expired_pending", Detail: "unmarshal", Err: uerr}
	}
	if ExpiryClaimed(existing) {
		if _, err := s.putReapMarker(ctx, existing); err != nil {
			return nil, err
		}
		return existing, nil
	}
	if existing.System || !PendingExpired(existing, now) {
		if err := s.dropStaleMarker(ctx, id); err != nil {
			return nil, err
		}
		return nil, &AccountNotPendingError{ID: existing.ID, Lifecycle: string(existing.Lifecycle)}
	}
	if err := s.guardBootstrapAdmin(existing, nil); err != nil {
		return nil, err
	}
	claim := *existing.PendingExpiresAt
	existing.ExpiryClaim = &claim
	if _, err := s.putReapMarker(ctx, existing); err != nil {
		return nil, err
	}
	if _, err := s.markDeleting(ctx, id, base, existing); err != nil {
		// Lost the record, perhaps to an overlapping claim that won it.
		// The marker stays: this claim's write may have landed over the
		// winner's, so it may be the only record of the winner's deletion,
		// and removing it would need a compensating write a process stop
		// can skip. Both claims name the same expiry. A marker left behind
		// for an account that is no longer claimed is dropped by the next
		// claim of it (dropStaleMarker), or by the winner's reap.
		return nil, err
	}
	// Won the record. A stale-marker sweep that read the record before this
	// claim landed may have dropped this claim's marker, so write it again
	// now the claim is durable: no sweep drops a marker of a claimed record.
	if _, err := s.putReapMarker(ctx, existing); err != nil {
		return nil, err
	}
	return existing, nil
}

// dropStaleMarker removes id's reap marker when one atomic compare-and-delete,
// made after the record was read present and not claimed for expiry, proves
// it unneeded. Any other marker stays: it records a claim that won, which its
// reap or the next sweep finishes.
func (s *kvUserStore) dropStaleMarker(ctx context.Context, id uint64) error {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		// Without a compare-and-delete no single operation can prove the
		// marker unneeded; leaving it costs a no-op on the next sweep.
		return nil
	}
	// The marker is read before the primary: a claim that wins after the
	// primary read below writes its marker again after its claim lands, so
	// those bytes cannot be the ones read here, and the compare-and-delete
	// can only remove a marker of a claim that had not won when the primary
	// was read.
	read, err := s.store.Get(ctx, reapMarkerKey(id))
	if err != nil {
		return &StoreError{Op: "claim_expired_pending", Detail: "reap marker", Err: err}
	}
	if read == nil {
		return nil
	}
	raw, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return &StoreError{Op: "claim_expired_pending", Detail: "primary lookup", Err: err}
	}
	if raw == nil {
		// A claim won and deleted the record: the marker is its recovery
		// record, which its reap or the next sweep finishes and drops.
		return nil
	}
	current := &User{}
	if err := json.Unmarshal(raw, current); err != nil {
		return &StoreError{Op: "claim_expired_pending", Detail: "unmarshal", Err: err}
	}
	if ExpiryClaimed(current) {
		return nil
	}
	if _, err := atomicStore.CompareAndDelete(ctx, reapMarkerKey(id), read); err != nil {
		return &StoreError{Op: "claim_expired_pending", Detail: "reap marker", Err: err}
	}
	return nil
}

// DeleteExpiredPending deletes the account only when it is pending and its
// TTL has run out at now (PendingExpired), or when ClaimExpiredPending has
// already claimed it (ExpiryClaimed), and returns the record it removed. Any
// other account is refused with *AccountNotPendingError and nothing is
// written.
//
// The condition is checked on the version the delete then claims by marking
// it deleting, so an activation that commits first makes the claim fail
// instead of the reaper removing an account that has just become active.
//
// An account whose primary record is already gone but whose reap marker
// remains was claimed and then interrupted after the primary delete: the
// identity claim is released, the reap audited, and the marker removed. The
// audit is at least once: a reap interrupted after its audit but before the
// marker is removed is audited again when it is finished.
func (s *kvUserStore) DeleteExpiredPending(ctx context.Context, id uint64, now time.Time) (*User, error) {
	// Establish the durable expiry claim (ExpiryClaim plus the reap marker)
	// BEFORE the delete mutates the account. Without it, deleteUser's
	// markDeleting clears PendingExpiresAt and records no claim, so a delete
	// that then fails part way leaves a deleting record PendingReapable
	// refuses and every sweep skips. Re-claiming an already-claimed account
	// only re-asserts its marker; a record already gone falls through to the
	// marker path below.
	if _, err := s.ClaimExpiredPending(ctx, id, now); err != nil {
		return nil, err
	}
	u, err := s.deleteUser(ctx, id, func(u *User) error {
		if !PendingReapable(u, now) {
			return &AccountNotPendingError{ID: u.ID, Lifecycle: string(u.Lifecycle)}
		}
		return nil
	})
	var notFound *UserNotFoundError
	if err == nil || id == 0 || !errors.As(err, &notFound) {
		return u, err
	}
	marker, merr := s.readReapMarker(ctx, id)
	if merr != nil {
		return nil, merr
	}
	if marker == nil {
		return nil, err
	}
	if ferr := s.forgetIdentity(ctx, id, marker.TenantID); ferr != nil {
		return nil, &StoreError{Op: "delete", Detail: "identity index", Err: ferr}
	}
	gone := marker.user()
	if err := s.finishReap(ctx, gone, marker.ExpiryClaim); err != nil {
		return nil, err
	}
	return gone, nil
}

// AuditActionPendingReaped is the audit action of a pending account the
// reaper deleted because its TTL ran out.
const AuditActionPendingReaped = "pending_reaped"

// reapMarker is the durable record of a reaper claim, kept under
// reapMarkerKey until the claimed account is fully deleted. It carries what
// finishing the delete needs once the primary record is gone: the tenant
// whose identity claim to release, and the audit's attributes.
type reapMarker struct {
	ID          uint64     `json:"id"`
	TenantID    string     `json:"tenantID"`
	Username    string     `json:"username"`
	ExpiryClaim *time.Time `json:"expiryClaim,omitempty"`
	// Claimant is a per-write random token. It makes each claim's marker
	// distinct, so a claim that lost the record can delete, by
	// compare-and-delete, the marker it wrote and never one another claim
	// wrote over it.
	Claimant string `json:"claimant,omitempty"`
}

// user is the claimed account as far as the marker describes it.
func (m *reapMarker) user() *User {
	return &User{ID: m.ID, TenantID: m.TenantID, Username: m.Username, Lifecycle: LifecycleDeleting, ExpiryClaim: m.ExpiryClaim}
}

func reapMarkerKey(id uint64) string {
	return keyPrefixReap + idStringKey(id)
}

// putReapMarker writes a fresh marker for u and returns its exact bytes, the
// value a compare-and-delete of this write must match.
func (s *kvUserStore) putReapMarker(ctx context.Context, u *User) ([]byte, error) {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, &StoreError{Op: "claim_expired_pending", Detail: "reap marker token", Err: err}
	}
	b, err := json.Marshal(&reapMarker{
		ID: u.ID, TenantID: u.TenantID, Username: u.Username, ExpiryClaim: u.ExpiryClaim,
		Claimant: hex.EncodeToString(token[:]),
	})
	if err != nil {
		return nil, &StoreError{Op: "claim_expired_pending", Detail: "reap marker", Err: err}
	}
	if err := s.store.Put(ctx, reapMarkerKey(u.ID), b); err != nil {
		return nil, &StoreError{Op: "claim_expired_pending", Detail: "reap marker", Err: err}
	}
	return b, nil
}

// readReapMarker returns the account's reap marker, or nil when it has none.
func (s *kvUserStore) readReapMarker(ctx context.Context, id uint64) (*reapMarker, error) {
	b, err := s.store.Get(ctx, reapMarkerKey(id))
	if err != nil {
		return nil, &StoreError{Op: "reap_marker", Detail: "lookup", Err: err}
	}
	if b == nil {
		return nil, nil
	}
	m := &reapMarker{}
	if err := json.Unmarshal(b, m); err != nil {
		return nil, &StoreError{Op: "reap_marker", Detail: "unmarshal", Err: err}
	}
	return m, nil
}

// finishReap audits a reaped account and then removes its reap marker, the
// last step of a reap: the marker goes only once everything else has.
func (s *kvUserStore) finishReap(ctx context.Context, u *User, expiry *time.Time) error {
	attrs := map[string]any{
		"username": u.Username,
		"tenantID": u.TenantID,
	}
	if expiry != nil {
		attrs["pendingExpiresAt"] = expiry.Format(time.RFC3339Nano)
	}
	// Named explicitly: the reaper runs with no caller identity, so the
	// tenant cannot come from one.
	s.emitAuditForTenant(ctx, u.TenantID, AuditActionPendingReaped, u.ID, attrs)
	if err := s.store.Delete(ctx, reapMarkerKey(u.ID)); err != nil {
		return &StoreError{Op: "delete", Detail: "reap marker", Err: err}
	}
	return nil
}

// ListExpiryClaims returns the ids of the tenant's accounts that carry a reap
// marker: claimed by the reaper and not yet fully deleted. The reaper adds
// them to its sweep because a delete interrupted after the tenant index was
// removed leaves an account ListUsers no longer returns.
func (s *kvUserStore) ListExpiryClaims(ctx context.Context, tenantID string) ([]uint64, error) {
	if tenantID == "" {
		tenantID = tenantid.System
	}
	var ids []uint64
	err := s.store.Scan(ctx, keyPrefixReap, func(_ string, value []byte) error {
		m := &reapMarker{}
		if err := json.Unmarshal(value, m); err != nil {
			return &StoreError{Op: "list_expiry_claims", Detail: "unmarshal", Err: err}
		}
		owner := m.TenantID
		if owner == "" {
			owner = tenantid.System
		}
		if owner == tenantID && m.ID != 0 {
			ids = append(ids, m.ID)
		}
		return nil
	})
	if err != nil {
		var serr *StoreError
		if errors.As(err, &serr) {
			return nil, err
		}
		return nil, &StoreError{Op: "list_expiry_claims", Detail: "scan", Err: err}
	}
	return ids, nil
}

// deleteUser is DeleteUser with an optional guard evaluated on the record it
// read, before anything is written; a guard error refuses the delete.
func (s *kvUserStore) deleteUser(ctx context.Context, id uint64, guard func(*User) error) (_ *User, retErr error) {
	if id == 0 {
		return nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	// Read the RAW bytes: this delete commits against the version it read, so a
	// concurrent update cannot slip a new handle past it. Without that, an
	// UpdateUser that claims a new email between this read and the primary
	// delete leaves its entry pointing at a record this call then removes —
	// resolving the canonical login key to a missing user and reserving that
	// address until someone repairs it by hand (Codex, PR #191).
	base, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return nil, &StoreError{Op: "delete", Detail: "primary lookup", Err: err}
	}
	if base == nil {
		return nil, &UserNotFoundError{ID: id}
	}
	existing := &User{}
	if uerr := json.Unmarshal(base, existing); uerr != nil {
		return nil, &StoreError{Op: "delete", Detail: "unmarshal", Err: uerr}
	}
	if existing.System {
		return nil, &SystemUserImmutableError{ID: id}
	}
	if guard != nil {
		if gerr := guard(existing); gerr != nil {
			return nil, gerr
		}
	}
	// Kept for the audit: marking the record deleting below clears it.
	pendingExpiresAt := existing.PendingExpiresAt
	if pendingExpiresAt == nil && existing.ExpiryClaim != nil {
		// A reaper claim (ClaimExpiredPending) already marked the record and
		// moved the expiry it acted on into ExpiryClaim.
		pendingExpiresAt = existing.ExpiryClaim
	}
	// Under "required" a node without its bootstrap admin refuses to boot,
	// so the admin is not deleted. Checked before markDeleting, which commits
	// against the version read here: a concurrent change cannot slip past it.
	if err := s.guardBootstrapAdmin(existing, nil); err != nil {
		return nil, err
	}

	// CLAIM the record by marking it deleting, conditionally on the version just
	// read, BEFORE the cascade removes anything.
	//
	// This is the invariant LifecycleDeleting exists for, applied to qrdb's own
	// delete rather than only to a consumer's. Until the mark lands, this call
	// has not won the record: another writer can still bind a credential or
	// change a handle, and the cascade below would then be sweeping a snapshot
	// that no longer describes the account. Marking first collapses that to one
	// question — did we win? — asked once, before any destructive step.
	//
	// It also makes the account UNAUTHENTICABLE from the first write instead of
	// from the last. Between the mark and the primary delete the record still
	// exists, and without the mark it stays fully able to log in throughout,
	// including through a credential another caller binds in that window.
	//
	// The state is terminal, so a delete that fails part way leaves an account
	// that cannot authenticate and cannot be re-enabled. That is the correct
	// direction to fail: the deletion HAS begun, and a retry of DeleteUser
	// finishes it (re-asserting the mark is a no-op). An account silently
	// restored to service by a half-finished delete would be the worse outcome.
	marked, merr := s.markDeleting(ctx, id, base, existing)
	if merr != nil {
		return nil, merr
	}
	// Everything below commits against the MARKED version, which is now the
	// record on disk.
	base = marked

	idBytes := encodeID(id)

	// Index removals are recorded so any outcome that leaves the record ALIVE
	// can put them back.
	//
	// The compensation is DEFERRED, installed before the first removal. It used
	// to run only after the conditional delete, which meant an ordinary backend
	// error partway through — a failed username release after the tenant index
	// was already gone — returned immediately and left a live record missing
	// indexes: present, unlistable, and unreachable by whichever handles had
	// been removed by then (Codex, PR #191). Every early return is now covered
	// by construction rather than by remembering to call the restore.
	var releasedKeys []string
	var committed bool
	defer func() {
		if retErr == nil || committed || len(releasedKeys) == 0 {
			return
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		defer cancel()

		// WHAT to restore depends on the outcome, and restoring everything is
		// wrong in two of the three cases.
		restore := releasedKeys
		var failures []error

		var unknown *CommitOutcomeUnknownError
		var lost *ConcurrentUpdateError
		switch {
		case errors.As(retErr, &unknown):
			// The delete may have committed. Putting handles back would then
			// leave them resolving to a record that is gone, and leaving them
			// off is recoverable, so touch nothing and let the caller reconcile.
			return
		case errors.As(retErr, &lost):
			// Lost to a concurrent update — which may itself have moved the
			// username or email. Restoring every released key would recreate
			// stale aliases for handles the winning record no longer owns.
			//
			// A delete claims nothing, so only the restore side is reconciled.
			if len(releasedKeys) == 0 {
				break
			}
			needed, cerr := s.handlesTheWinnerNeeds(cctx, id)
			if cerr != nil {
				restore = nil
				failures = append(failures, cerr)
			} else {
				restore = intersecting(releasedKeys, needed)
			}
		}

		for i := len(restore) - 1; i >= 0; i-- {
			if rerr := s.restoreHandle(cctx, restore[i], idBytes); rerr != nil {
				failures = append(failures, rerr)
			}
		}
		if len(failures) > 0 {
			retErr = &IndexCompensationError{Op: "delete", UserID: id, Cause: retErr, Failures: failures}
		}
	}()

	// ORDER IS LOAD-BEARING — see the equivalent note in role.DeleteRole. The
	// primary record is removed LAST of the store's writes and the identity
	// claim after it, so an interrupted delete is recoverable by a plain
	// retry: before the primary delete the record is still findable and the
	// idempotent index deletes re-run; after it, ONLY the claim can remain,
	// which is what lets tenant.ReconcileDeletedIdentity finish the job
	// instead of reporting success over leaked index entries.

	// Delete tenant index. Tracked like every other removal: it is not a unique
	// handle, but a lost delete that fails to restore it leaves a LIVE record
	// invisible to ListUsers and every tenant-prefix scan.
	tenantKey := tenantIndexKey(existing.TenantID, id)
	if err := s.store.Delete(ctx, tenantKey); err != nil {
		return nil, &StoreError{Op: "delete", Detail: "tenant index", Err: err}
	}
	releasedKeys = append(releasedKeys, tenantKey)

	// Delete username index.
	usernameKey := usernameIndexKey(existing.TenantID, existing.Username)
	removedName, err := s.releaseHandle(ctx, usernameKey, idBytes)
	if err != nil {
		return nil, &StoreError{Op: "delete", Detail: "username index", Err: err}
	}
	if removedName {
		releasedKeys = append(releasedKeys, usernameKey)
	}

	// Delete email index. Before the primary delete, like every other index, so
	// an interrupted delete leaves the record findable and a plain retry re-runs
	// the idempotent index removals.
	if existing.Email != "" {
		emailKey := emailIndexKey(existing.TenantID, existing.Email)
		removedEmail, err := s.releaseHandle(ctx, emailKey, idBytes)
		if err != nil {
			return nil, &StoreError{Op: "delete", Detail: "email index", Err: err}
		}
		if removedEmail {
			releasedKeys = append(releasedKeys, emailKey)
		}
	}

	// Delete any mTLS SPKI-thumbprint index entries.
	for _, b := range existing.CertBindings {
		scoped := certThumbprintIndexKey(existing.TenantID, b.Thumbprint)
		removedScoped, err := s.releaseHandle(ctx, scoped, idBytes)
		if err != nil {
			return nil, &StoreError{Op: "delete", Detail: "cert index", Err: err}
		}
		if removedScoped {
			releasedKeys = append(releasedKeys, scoped)
		}

		legacy := legacyCertThumbprintIndexKey(b.Thumbprint)
		removedLegacy, err := s.releaseHandle(ctx, legacy, idBytes)
		if err != nil {
			return nil, &StoreError{Op: "delete", Detail: "legacy cert index", Err: err}
		}
		if removedLegacy {
			releasedKeys = append(releasedKeys, legacy)
		}
	}

	// Delete the primary record LAST, and CONDITIONALLY on the version this call
	// read. An unconditional delete let a concurrent update slip a newly claimed
	// handle past the snapshot above: that entry survived and resolved to a
	// record this call then removed.
	//
	// Losing means the record still exists and still owns handles this call has
	// released, so they are put back before reporting the conflict.
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, &StoreError{Op: "delete", Detail: "conditional delete", Err: ErrStoreNotAtomic}
	}
	deleted, derr := atomicStore.CompareAndDelete(ctx, primaryKey(id), base)
	if derr != nil {
		// AMBIGUOUS, and by this point every index is already gone. Returning
		// "unknown" without looking would leave a LIVE record with no tenant,
		// username, email or cert entry — unreachable by listing or by any
		// lookup. Read back and let the record say which world we are in, the
		// same way UpdateUser does.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		actual, rerr := s.store.Get(rctx, primaryKey(id))
		rcancel()
		switch {
		case rerr != nil:
			return nil, &CommitOutcomeUnknownError{ID: id, Err: derr}
		case actual == nil:
			// It landed: the record is gone and the indexes should be too, so
			// the deferred restore must stand down.
			committed = true
			deleted = true
		case bytes.Equal(actual, base):
			// It did not land and nothing else moved: the defer puts the
			// indexes back.
			return nil, &StoreError{Op: "delete", Detail: "primary", Err: derr}
		default:
			// The record survives in a form somebody else committed.
			return nil, &ConcurrentUpdateError{ID: id}
		}
	}
	if !deleted {
		return nil, &ConcurrentUpdateError{ID: id}
	}
	committed = true
	// Only the call whose conditional delete removed the record gets here, so
	// the account's slot is freed once.
	if s.quota != nil {
		s.quota.Release(ctx, existing.TenantID, quota.ResourceUsers)
	}

	// Release the claim. A stale one would keep routing the id to a tenant
	// that no longer holds it, and the id is never reissued, so nothing later
	// would correct it. If this fails the retry path completes it
	// (routingUserService.DeleteUser).
	if err := s.forgetIdentity(ctx, id, existing.TenantID); err != nil {
		return nil, &StoreError{Op: "delete", Detail: "identity index", Err: err}
	}

	if guard != nil {
		// Only the reaper deletes through a guard: its removals are audited
		// as their own action, with the expiry that justified them, and its
		// reap marker goes last.
		if err := s.finishReap(ctx, existing, pendingExpiresAt); err != nil {
			return nil, err
		}
	} else {
		s.emitAuditForTenant(ctx, "", "delete", id, map[string]any{
			"username": existing.Username,
			"tenantID": existing.TenantID,
		})
		// An account the reaper had claimed keeps its reap marker. The
		// reaper purges the account's factors and credential indexes after
		// its claim, and that purge may have failed: this delete purges
		// nothing, so dropping the marker here would strand them and lose
		// the pending_reaped audit. The next sweep reads the marker, purges,
		// finishes the record's identity and audits the reap, and only then
		// removes the marker (DeleteExpiredPending, finishReap).
	}
	// Deleting the admin (possible only under "enrolled") leaves no deadline.
	if IsBootstrapAdmin(existing) {
		s.observeBootstrapAdmin(nil)
	}

	return existing, nil
}

// ListUsers returns a paginated list of users for the given tenant by
// scanning the tenant index prefix.
func (s *kvUserStore) ListUsers(ctx context.Context, req *ListUsersRequest) (*ListUsersResponse, error) {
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

	// Collect all user IDs for the tenant via the tenant index.
	prefix := keyPrefixTenant + tenantID + "/"
	var userIDs []uint64
	var scanErr error
	err := s.store.Scan(ctx, prefix, func(_ string, value []byte) error {
		id, decErr := decodeID(value)
		if decErr != nil {
			scanErr = decErr
			return decErr
		}
		userIDs = append(userIDs, id)
		return nil
	})
	if err != nil {
		if scanErr != nil {
			return nil, &StoreError{Op: "list", Detail: "decode tenant index value", Err: scanErr}
		}
		return nil, &StoreError{Op: "list", Detail: "scan tenant index", Err: err}
	}

	// Sort numerically for deterministic pagination.
	sort.Slice(userIDs, func(i, j int) bool { return userIDs[i] < userIDs[j] })

	total := len(userIDs)
	start := (page - 1) * pageSize
	if start > total {
		start = total
	}
	end := start + pageSize
	if end > total {
		end = total
	}

	pageIDs := userIDs[start:end]
	users := make([]*User, 0, len(pageIDs))
	for _, id := range pageIDs {
		user, err := s.GetUser(ctx, id)
		if err != nil {
			return nil, err
		}
		users = append(users, user)
	}

	return &ListUsersResponse{
		Users:   users,
		Total:   total,
		HasMore: end < total,
	}, nil
}

// EnableUser activates a user account: the lifecycle transition to active.
func (s *kvUserStore) EnableUser(ctx context.Context, id uint64) error {
	if id == 0 {
		return &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	// Read the raw bytes: this writes the WHOLE record back, so committing
	// unconditionally would silently revert a concurrent UpdateUser — including
	// an email change whose index entry has already moved, leaving the login key
	// resolving to a record that no longer carries it.
	base, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return &StoreError{Op: "enable", Detail: "primary lookup", Err: err}
	}
	if base == nil {
		return &UserNotFoundError{ID: id}
	}
	user := &User{}
	if uerr := json.Unmarshal(base, user); uerr != nil {
		return &StoreError{Op: "enable", Detail: "unmarshal", Err: uerr}
	}

	// EnableUser is the lifecycle transition to active, not a boolean set. That
	// matters for the one case a boolean cannot express: an account already
	// marked deleting must not be re-enabled by a request that raced the
	// deletion, and a plain boolean set would do exactly that.
	if err := applyLifecycle(user, LifecycleActive); err != nil {
		return err
	}
	user.UpdatedAt = time.Now().UTC()

	data, err := json.Marshal(user)
	if err != nil {
		return &StoreError{Op: "enable", Detail: "marshal", Err: err}
	}

	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return &StoreError{Op: "enable", Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}
	swapped, serr := atomicStore.CompareAndSwap(ctx, primaryKey(id), base, data)
	switch {
	case serr != nil:
		// Ambiguous, not failed — see UpdateUser, and disambiguated the same
		// way. No index is involved here, so the only question is whether the
		// caller should treat the write as done.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		actual, rerr := s.store.Get(rctx, primaryKey(id))
		rcancel()
		switch {
		case rerr != nil:
			return &CommitOutcomeUnknownError{ID: id, Err: serr}
		case bytes.Equal(actual, data):
			// It landed — fall through to the audit path below. Returning here
			// let an account state change succeed with no audit record during a
			// backend failure.
		case bytes.Equal(actual, base):
			return &StoreError{Op: "enable", Detail: "put", Err: serr}
		default:
			return &ConcurrentUpdateError{ID: id}
		}
	case !swapped:
		return &ConcurrentUpdateError{ID: id}
	}

	s.emitAudit(ctx, "enable", id, map[string]any{
		"username":  user.Username,
		"tenantID":  user.TenantID,
		"lifecycle": string(user.Lifecycle),
	})
	return nil
}

// DisableUser deactivates a user account: the lifecycle transition to disabled.
func (s *kvUserStore) DisableUser(ctx context.Context, id uint64) error {
	if id == 0 {
		return &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	// Read the raw bytes: this writes the WHOLE record back, so committing
	// unconditionally would silently revert a concurrent UpdateUser — including
	// an email change whose index entry has already moved, leaving the login key
	// resolving to a record that no longer carries it.
	base, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return &StoreError{Op: "disable", Detail: "primary lookup", Err: err}
	}
	if base == nil {
		return &UserNotFoundError{ID: id}
	}
	user := &User{}
	if uerr := json.Unmarshal(base, user); uerr != nil {
		return &StoreError{Op: "disable", Detail: "unmarshal", Err: uerr}
	}

	// The transition to disabled, for the same reason EnableUser transitions:
	// the state, not the boolean, is what the record is. Disabling an account
	// already marked deleting is refused — the deletion is further along than
	// the disable, and letting a disable land on top of it would report a
	// success that changed nothing about the account's fate.
	prior := *user
	if err := applyLifecycle(user, LifecycleDisabled); err != nil {
		return err
	}
	// A disabled bootstrap admin cannot log in, so under "required" the
	// disable is refused -- judged against the version the swap below is
	// conditioned on.
	if err := s.guardBootstrapAdmin(&prior, user); err != nil {
		return err
	}
	user.UpdatedAt = time.Now().UTC()

	data, err := json.Marshal(user)
	if err != nil {
		return &StoreError{Op: "disable", Detail: "marshal", Err: err}
	}

	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return &StoreError{Op: "disable", Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}
	swapped, serr := atomicStore.CompareAndSwap(ctx, primaryKey(id), base, data)
	switch {
	case serr != nil:
		// Ambiguous, not failed — see UpdateUser, and disambiguated the same
		// way. No index is involved here, so the only question is whether the
		// caller should treat the write as done.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		actual, rerr := s.store.Get(rctx, primaryKey(id))
		rcancel()
		switch {
		case rerr != nil:
			return &CommitOutcomeUnknownError{ID: id, Err: serr}
		case bytes.Equal(actual, data):
			// It landed — fall through to the audit path below. Returning here
			// let an account state change succeed with no audit record during a
			// backend failure.
		case bytes.Equal(actual, base):
			return &StoreError{Op: "disable", Detail: "put", Err: serr}
		default:
			return &ConcurrentUpdateError{ID: id}
		}
	case !swapped:
		return &ConcurrentUpdateError{ID: id}
	}

	s.emitAudit(ctx, "disable", id, map[string]any{
		"username":  user.Username,
		"tenantID":  user.TenantID,
		"lifecycle": string(user.Lifecycle),
	})
	return nil
}

// SuspendUser moves an active user to LifecycleSuspended. Suspending a user
// already suspended succeeds and writes nothing; any other source state is
// refused with a *LifecycleTransitionError.
func (s *kvUserStore) SuspendUser(ctx context.Context, id uint64) error {
	return s.suspension(ctx, id, "suspend", LifecycleActive, LifecycleSuspended)
}

// UnsuspendUser moves a suspended user back to LifecycleActive. Unsuspending a
// user already active succeeds and writes nothing; any other source state is
// refused with a *LifecycleTransitionError.
func (s *kvUserStore) UnsuspendUser(ctx context.Context, id uint64) error {
	return s.suspension(ctx, id, "unsuspend", LifecycleSuspended, LifecycleActive)
}

// suspension is the one transition SuspendUser and UnsuspendUser share: from
// exactly one source state to one target, idempotent on the target. It is
// narrower than the lifecycle graph on purpose. The graph lets a locked
// account become suspended and any non-terminal one become active, but
// unsuspending is not enabling: a disabled or locked account brought back by
// an unsuspend would bypass the verb, permission and audit event that owns
// that state.
func (s *kvUserStore) suspension(ctx context.Context, id uint64, op string, from, to Lifecycle) error {
	if id == 0 {
		return &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	// Read the raw bytes and commit conditionally, as EnableUser does: the
	// WHOLE record is written back, so an unconditional put would revert a
	// concurrent UpdateUser.
	base, err := s.store.Get(ctx, primaryKey(id))
	if err != nil {
		return &StoreError{Op: op, Detail: "primary lookup", Err: err}
	}
	if base == nil {
		return &UserNotFoundError{ID: id}
	}
	user := &User{}
	if uerr := json.Unmarshal(base, user); uerr != nil {
		return &StoreError{Op: op, Detail: "unmarshal", Err: uerr}
	}

	switch user.Lifecycle {
	case to:
		return nil
	case from:
	default:
		return &LifecycleTransitionError{ID: id, From: user.Lifecycle, To: to}
	}

	prior := *user
	if err := applyLifecycle(user, to); err != nil {
		return err
	}
	// A suspended bootstrap admin cannot log in, so under "required" the
	// suspension is refused, exactly as DisableUser refuses it.
	if err := s.guardBootstrapAdmin(&prior, user); err != nil {
		return err
	}
	user.UpdatedAt = time.Now().UTC()

	data, err := json.Marshal(user)
	if err != nil {
		return &StoreError{Op: op, Detail: "marshal", Err: err}
	}

	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return &StoreError{Op: op, Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}
	swapped, serr := atomicStore.CompareAndSwap(ctx, primaryKey(id), base, data)
	switch {
	case serr != nil:
		// Ambiguous, not failed — disambiguated as EnableUser does.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		actual, rerr := s.store.Get(rctx, primaryKey(id))
		rcancel()
		switch {
		case rerr != nil:
			return &CommitOutcomeUnknownError{ID: id, Err: serr}
		case bytes.Equal(actual, data):
			// It landed — fall through to the audit path below.
		case bytes.Equal(actual, base):
			return &StoreError{Op: op, Detail: "put", Err: serr}
		default:
			return &ConcurrentUpdateError{ID: id}
		}
	case !swapped:
		return &ConcurrentUpdateError{ID: id}
	}

	s.emitAudit(ctx, op, id, map[string]any{
		"username":  user.Username,
		"tenantID":  user.TenantID,
		"lifecycle": string(user.Lifecycle),
	})
	return nil
}

// onlyReassertsLifecycle reports whether req asks for nothing except the
// lifecycle state the record already holds — the shape of a retried deletion
// marker, which must stay permitted on a terminal record so a partially
// completed deletion can be resumed.
//
// Like lastAuthOnly, it is an exhaustive field list: a field added to
// UpdateUserRequest without being named here would become writable on an
// account whose deletion has already begun.
func onlyReassertsLifecycle(req *UpdateUserRequest) bool {
	return req.Lifecycle != "" &&
		req.Username == "" &&
		req.Email == "" &&
		req.Name == "" &&
		req.LastAuth == nil &&
		req.RoleIDs == nil &&
		req.GroupIDs == nil &&
		req.pendingGroupIDs == nil &&
		req.RoleBindings == nil &&
		req.Attributes == nil &&
		req.CertBindings == nil &&
		req.AuthMethods == nil
}

// markDeleting commits the transition to LifecycleDeleting against the exact
// bytes the caller read, and returns the marked encoding so the deletion
// cascade can commit against it in turn.
//
// It is the delete's CLAIM on the record: winning it means no other writer held
// the record at that instant, and because the state is terminal none can take
// it afterwards — UpdateUser and AddCertBinding both refuse a terminal record.
// A record already marked is accepted, which is what makes a retried delete
// idempotent.
func (s *kvUserStore) markDeleting(ctx context.Context, id uint64, base []byte, existing *User) ([]byte, error) {
	if existing.Lifecycle == LifecycleDeleting {
		// Already claimed by an earlier attempt at this delete. Nothing to
		// commit, and `base` still describes the record on disk.
		return base, nil
	}
	if err := applyLifecycle(existing, LifecycleDeleting); err != nil {
		return nil, err
	}
	existing.UpdatedAt = time.Now().UTC()

	data, merr := json.Marshal(existing)
	if merr != nil {
		return nil, &StoreError{Op: "delete", Detail: "marshal delete marker", Err: merr}
	}

	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, &StoreError{Op: "delete", Detail: "mark deleting", Err: ErrStoreNotAtomic}
	}
	swapped, serr := atomicStore.CompareAndSwap(ctx, primaryKey(id), base, data)
	switch {
	case serr != nil:
		// AMBIGUOUS, and this is the CHEAPEST possible place to be ambiguous:
		// nothing has been deleted yet, so reading back to decide costs one Get
		// and either answer is actionable.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
		actual, rerr := s.store.Get(rctx, primaryKey(id))
		rcancel()
		switch {
		case rerr != nil:
			return nil, &CommitOutcomeUnknownError{ID: id, Err: serr}
		case bytes.Equal(actual, data):
			// It landed.
			return data, nil
		case bytes.Equal(actual, base):
			return nil, &StoreError{Op: "delete", Detail: "mark deleting", Err: serr}
		default:
			return nil, &ConcurrentUpdateError{ID: id}
		}
	case !swapped:
		return nil, &ConcurrentUpdateError{ID: id}
	}
	return data, nil
}

// lastAuthOnly reports whether req asks for nothing but a LastAuth bump.
//
// Every other mutable field must be at its zero value: a request that also
// renames the user, or moves its lifecycle, is an ordinary update and has to go
// through the index and transition machinery. The check is written as an
// exhaustive field list on purpose — a field added to UpdateUserRequest without
// being named here would silently be DROPPED by the fast path, so the list is
// the one place that has to be kept in step, and `mergeLastAuth` writes nothing
// but the timestamp.
func lastAuthOnly(req *UpdateUserRequest) bool {
	return req.LastAuth != nil &&
		req.Username == "" &&
		req.Email == "" &&
		req.Name == "" &&
		req.Lifecycle == "" &&
		req.RoleIDs == nil &&
		req.GroupIDs == nil &&
		req.pendingGroupIDs == nil &&
		req.RoleBindings == nil &&
		req.Attributes == nil &&
		req.CertBindings == nil &&
		req.AuthMethods == nil
}

// lastAuthMergeAttempts bounds the retry on a lost conditional commit. The
// merge is commutative, so a retry is always correct; the bound exists so a
// pathologically contended record cannot hold a login request open forever. It
// is small because each attempt is a fresh read plus one compare-and-swap with
// no backoff, and a login that loses three consecutive races to other writers of
// the SAME user record has a contention problem no retry count will fix.
const lastAuthMergeAttempts = 3

// mergeLastAuth raises a user's LastAuth to at (a high-water-mark merge) and
// returns the resulting record.
//
// It writes NOTHING when the stored value is already at or after at. That is
// the common case for a duplicate or delayed login report, and skipping the
// write means such a report costs one read and cannot lose a race at all.
//
// On a lost conditional commit it retries rather than reporting
// ConcurrentUpdateError, because unlike every other update this one has nothing
// stale to reconcile: the value it wants to commit is a function of the request
// and whatever is stored now, so re-reading and recomputing is always correct.
// The retry is bounded and has no sleep — each attempt re-reads, which is the
// only thing that could change the outcome.
func (s *kvUserStore) mergeLastAuth(ctx context.Context, id uint64, at time.Time) (*User, error) {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, &StoreError{Op: "record_auth", Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}

	var lastConflict error
	for attempt := 0; attempt < lastAuthMergeAttempts; attempt++ {
		base, err := s.store.Get(ctx, primaryKey(id))
		if err != nil {
			return nil, &StoreError{Op: "record_auth", Detail: "primary lookup", Err: err}
		}
		if base == nil {
			return nil, &UserNotFoundError{ID: id}
		}
		existing := &User{}
		if uerr := json.Unmarshal(base, existing); uerr != nil {
			return nil, &StoreError{Op: "record_auth", Detail: "unmarshal", Err: uerr}
		}

		// The terminal guard applies HERE TOO. This path runs before
		// UpdateUser's own check — that is the point of it being a fast path —
		// so without this the one mutation that could still land on an account
		// whose deletion has begun would be the login timestamp. It would also
		// be a lie: a deleting account cannot authenticate, so a successful
		// authentication is not something that happened to it.
		if existing.Lifecycle.Terminal() {
			return nil, &LifecycleTransitionError{
				ID:   existing.ID,
				From: existing.Lifecycle,
				To:   existing.Lifecycle,
			}
		}
		// Only an account that can authenticate has a login to record. The
		// check reads the record this attempt swaps against, so a suspend or
		// disable that commits after a caller's own lifecycle read, and
		// before this write, refuses the write instead of stamping it.
		if !existing.Lifecycle.CanAuthenticate() {
			return nil, &AccountNotActiveError{ID: existing.ID, Lifecycle: existing.Lifecycle}
		}

		// Already at or past the mark: nothing to commit, and therefore no race
		// to lose.
		if existing.LastAuth != nil && !at.After(*existing.LastAuth) {
			return existing, nil
		}

		stamp := at
		existing.LastAuth = &stamp
		existing.UpdatedAt = time.Now().UTC()

		data, merr := json.Marshal(existing)
		if merr != nil {
			return nil, &StoreError{Op: "record_auth", Detail: "marshal", Err: merr}
		}

		swapped, serr := atomicStore.CompareAndSwap(ctx, primaryKey(id), base, data)
		switch {
		case serr != nil:
			// AMBIGUOUS, exactly as in UpdateUser: a non-nil error means the
			// outcome is unknown. Read back to decide rather than guessing.
			// No index is involved here, so the only question is whether the
			// write landed.
			rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
			actual, rerr := s.store.Get(rctx, primaryKey(id))
			rcancel()
			switch {
			case rerr != nil:
				return nil, &CommitOutcomeUnknownError{ID: id, Err: serr}
			case bytes.Equal(actual, data):
				// It landed; fall through to the audit below.
			case bytes.Equal(actual, base):
				return nil, &StoreError{Op: "record_auth", Detail: "put", Err: serr}
			default:
				// Someone else committed. Re-read and merge against theirs.
				lastConflict = &ConcurrentUpdateError{ID: id}
				continue
			}
		case !swapped:
			lastConflict = &ConcurrentUpdateError{ID: id}
			continue
		}

		s.emitAudit(ctx, "record_auth", id, map[string]any{
			"username":  existing.Username,
			"tenantID":  existing.TenantID,
			"lifecycle": string(existing.Lifecycle),
		})
		return existing, nil
	}

	// Exhausted the bound. The mark was not raised, and saying so is better than
	// pretending: the caller decides whether a login timestamp is worth another
	// attempt.
	return nil, lastConflict
}

// encodeID returns the fixed-width 8-byte big-endian encoding of a user ID.
// Big-endian preserves numeric order under the KVStore's lexical key ordering.
func encodeID(id uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], id)
	return b[:]
}

// idStringKey returns the canonical key-segment encoding of a user ID: the
// fixed-width 8-byte big-endian bytes as a string. It is used inside KEYS so
// scan order is numeric.
func idStringKey(id uint64) string {
	b := encodeID(id)
	return string(b)
}

// decodeID decodes an 8-byte big-endian user-id index value. It returns an
// IDEncodingError when the value is not exactly 8 bytes.
func decodeID(b []byte) (uint64, error) {
	if len(b) != 8 {
		return 0, &IDEncodingError{Length: len(b)}
	}
	return binary.BigEndian.Uint64(b), nil
}

// IDEncodingError is returned when a stored user-id index value does not have
// the expected fixed-width 8-byte big-endian form.
type IDEncodingError struct {
	Length int
}

// Error returns a human-readable description of the encoding failure.
func (e *IDEncodingError) Error() string {
	return "user: malformed id index value: expected 8 bytes, got " + strconv.Itoa(e.Length)
}

// primaryKey builds the primary record key for a user ID.
func primaryKey(id uint64) string {
	return keyPrefixPrimary + idStringKey(id)
}

// PrimaryRecordKey returns the exact storage key a user's primary record is
// read from and written to (go-qrdb#560 review A). It is primaryKey, exported
// for a caller outside this package that needs to watch a specific user's
// record directly -- firstboot.WatchForAdminBound watches
// PrimaryRecordKey(adminID) on the replicated store to learn, on every node
// and without a restart, the moment the bootstrap admin's certificate binds
// on another node (typically the Raft leader). The byte-level encoding
// (idStringKey's fixed-width big-endian form, not a decimal string) is an
// implementation detail a caller could not reproduce correctly on its own,
// which is why this wraps primaryKey rather than asking the caller to build
// the key itself.
func PrimaryRecordKey(id uint64) string {
	return primaryKey(id)
}

// tenantIndexKey builds the tenant index key for a user within a tenant.
func tenantIndexKey(tenantID string, userID uint64) string {
	return keyPrefixTenant + tenantID + "/" + idStringKey(userID)
}

// usernameIndexKey builds the username secondary index key.
func usernameIndexKey(tenantID, username string) string {
	return keyPrefixUsername + tenantID + "/" + username
}

// claimHandle atomically reserves a secondary-index key for a user id.
//
// It reports taken=true when another record already holds the handle. A
// Get-then-Put would not: two callers can both observe the key absent in the
// window between the two operations and both write, so the last write wins and
// the loser is left as an enabled user whose login key resolves to somebody
// else's record — identity-index corruption, not a lost update
// (Codex review, go-qrdb PR #191; the same hazard kvstore.AtomicKVStore's own
// doc comment warns about).
//
// It FAILS CLOSED when the store cannot claim atomically. A fallback to
// Get-then-Put here would be a uniqueness guarantee that silently is not one,
// which is worse than refusing: the caller believes the handle is exclusive.
// Every production KVStore behind a user store (barrier, namespaced, service,
// database) implements AtomicKVStore.
func (s *kvUserStore) claimHandle(ctx context.Context, key string, idBytes []byte) (taken bool, err error) {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, ErrStoreNotAtomic
	}
	stored, perr := atomicStore.PutIfAbsent(ctx, key, idBytes)
	if perr != nil {
		return false, perr
	}
	return !stored, nil
}

// claimNewHandle claims key for idBytes, a user id the calling create has
// just generated, and records the key in claimed for that create's rollback.
// It records the key even when the claim fails: a proposal that timed out
// after it was submitted may still commit, and a claim that lands with no
// record behind it makes the handle answer "already exists" forever. Nothing
// else can hold a freshly generated id, so the rollback's guarded release
// removes the claim if it landed and nothing if it did not. A store that
// cannot claim at all is the one failure that is not recorded.
func (s *kvUserStore) claimNewHandle(ctx context.Context, key string, idBytes []byte, claimed *[]string) (taken bool, err error) {
	taken, err = s.claimHandle(ctx, key, idBytes)
	if (err == nil && !taken) || (err != nil && !errors.Is(err, ErrStoreNotAtomic)) {
		*claimed = append(*claimed, key)
	}
	return taken, err
}

// releaseClaims gives back handle keys this call reserved but did not commit.
//
// It uses CompareAndDelete, never Delete: a guarded create paired with an
// unguarded release is half a primitive (see kvstore.AtomicKVStore, go-qrdb#41).
// Between our claim failing and this release, another caller can legitimately
// take the key — an unguarded delete would then remove THEIR claim and leave a
// live record's handle unreserved. Comparing against our own id makes the
// release a no-op in exactly that case.
//
// It runs on a context detached from the caller's, for the reason given on
// UpdateUser: the likeliest failure is a canceled or expired context, and a
// release issued on it would not run.
//
// It RETURNS the releases that failed rather than discarding them. A claim this
// call could not give back is a login handle reserved against a user record that
// was never written: a later create for the same address sees the key taken and
// reports a duplicate, while every lookup through it resolves to nothing. That
// is unreachable-by-design state, it does not heal, and the caller is the only
// party positioned to escalate it — so CreateUser wraps these in an
// IndexCompensationError exactly as UpdateUser and DeleteUser already do.
//
// A release that removed nothing but errored NOT is not a failure: between our
// claim being abandoned and this release, another caller may legitimately hold
// the key, and comparing against our own id makes the delete a correct no-op in
// precisely that case. Only a store error means the handle may still be ours.
func (s *kvUserStore) releaseClaims(ctx context.Context, keys []string, idBytes []byte) []error {
	if len(keys) == 0 {
		return nil
	}
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		// Unreachable in practice: claiming a handle needs the same interface,
		// so a non-atomic store fails at claimHandle with ErrStoreNotAtomic and
		// never reaches here with keys to release. Reported rather than dropped
		// because "we could not release" is the one thing this function exists
		// to tell the caller.
		return []error{ErrStoreNotAtomic}
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
	defer cancel()
	var failures []error
	for i := len(keys) - 1; i >= 0; i-- {
		if _, err := atomicStore.CompareAndDelete(cctx, keys[i], idBytes); err != nil {
			failures = append(failures, err)
		}
	}
	return failures
}

// handleClaimAttempts bounds claimOrHolder. Each extra attempt needs another
// caller to insert AND release the key inside one claim-then-read window, so a
// handful is ample; the bound turns sustained churn into a typed error rather
// than a spin.
const handleClaimAttempts = 8

// claimOrHolder claims a handle index key for idBytes or reports who holds it.
// A nil holder means THIS call inserted the key; otherwise holder is the
// stored owner id, which may be idBytes itself.
//
// A failed claim and the read of its holder are two steps, and the holder can
// release the key between them. That is a concurrent update moving off the
// handle -- withdrawing the binding, renaming away -- and it leaves the key
// FREE, so the claim is simply taken again. Reading the absence as a conflict
// was wrong both ways: it refused a handle nobody held, and the cert path
// reported it as bound to user 0 (a lost withdrawal race surfaced as "already
// bound to user 0" instead of being judged against the winner).
//
// A store failure is a store failure: it is returned, never read as a
// conflict (Codex, PR #191).
func (s *kvUserStore) claimOrHolder(ctx context.Context, key string, idBytes []byte) (holder []byte, err error) {
	for range handleClaimAttempts {
		taken, cerr := s.claimHandle(ctx, key, idBytes)
		if cerr != nil {
			return nil, cerr
		}
		if !taken {
			return nil, nil
		}
		raw, gerr := s.store.Get(ctx, key)
		if gerr != nil {
			return nil, gerr
		}
		if raw != nil {
			return raw, nil
		}
	}
	return nil, &HandleContendedError{Key: key, Attempts: handleClaimAttempts}
}

// heldByOther reports whether holder, as returned by claimOrHolder, names a
// user other than self. A holder that cannot be decoded is an error, not a
// conflict: only a decoded owner justifies telling a caller the handle is
// someone else's.
func heldByOther(holder []byte, self uint64) (uint64, bool, error) {
	if holder == nil {
		return 0, false, nil
	}
	owner, err := decodeID(holder)
	if err != nil {
		return 0, false, err
	}
	return owner, owner != self, nil
}

// releaseHandle removes a handle index entry only while it still names this
// user. Delete would remove it unconditionally.
//
// The window is real and the same one the rollback guards: a record can move
// off a handle (UpdateUser) and another account can legitimately claim it before
// a caller holding a STALE read of the first record gets round to deleting what
// it believes is that record's handle. An unguarded delete then evicts the new
// owner, leaving their live account unreachable by its own unique key. Comparing
// against our own id makes the delete a no-op in exactly that case.
//
// A missing or re-owned key is NOT an error: the entry is gone or belongs to
// somebody else, which is the desired end state either way.
// It reports whether THIS call removed the entry. That fact is not incidental:
// compensation may only undo what its own invocation did, and discarding it
// meant a key that was already absent — the normal state of a legacy index after
// migration — got recorded as released and then RECREATED by a failed update's
// rollback, reversing the migration and leaving persistent lookup state the
// operation never touched (Codex, PR #191).
func (s *kvUserStore) releaseHandle(ctx context.Context, key string, idBytes []byte) (bool, error) {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, ErrStoreNotAtomic
	}
	return atomicStore.CompareAndDelete(ctx, key, idBytes)
}

// handlesTheWinnerStillNeeds filters keys this call released down to those the
// COMMITTED record still depends on.
//
// It exists because "we lost the race" does not imply "the winner retired the
// handles we retired". A losing update that changed the email may have lost to
// one that only changed a display name, and that winner's record still resolves
// through the old email — which this call has just deleted.
//
// The three outcomes are distinct and the middle one is easy to get wrong:
//
//	winner exists      -> restore the subset it still relies on
//	winner is GONE     -> restore NOTHING. The race was lost to a DELETE, and
//	                      putting handles back would leave login indexes
//	                      resolving to a record that no longer exists.
//	cannot read it     -> restore nothing and say so, so the caller reports an
//	                      unresolved compensation instead of guessing.
//
// An earlier version restored everything on any read failure, reasoning that a
// stale entry is more visible than a missing one. That is true when the record
// survives and false when it does not — and "not found" is exactly the reply a
// concurrent delete produces (Codex, PR #191).
func (s *kvUserStore) handlesTheWinnerNeeds(ctx context.Context, id uint64) (map[string]bool, error) {
	winner, err := s.GetUser(ctx, id)
	if err != nil {
		var notFound *UserNotFoundError
		if errors.As(err, &notFound) {
			// The winner was a DELETE. It needs nothing, so every claim is
			// released and no release is restored — an empty set says exactly
			// that, and is not the same as the nil an error returns.
			return map[string]bool{}, nil
		}
		return nil, err // undecidable: touch nothing, and report it
	}

	needed := map[string]bool{
		usernameIndexKey(winner.TenantID, winner.Username): true,
		// The tenant index is not a unique handle, but a surviving record needs
		// it or it vanishes from ListUsers and every tenant-prefix scan. Omitting
		// it here made a lost DELETE drop a live record from its tenant index —
		// the same class of miss as leaving it out of releasedKeys two rounds
		// earlier, now on the restore side.
		tenantIndexKey(winner.TenantID, winner.ID): true,
	}
	if winner.Email != "" {
		needed[emailIndexKey(winner.TenantID, winner.Email)] = true
	}
	for _, b := range winner.CertBindings {
		needed[certThumbprintIndexKey(winner.TenantID, b.Thumbprint)] = true
	}

	// The legacy un-scoped cert key is deliberately ABSENT from this set.
	//
	// It is a migration artefact: GetUserByCertThumbprint reads it only as a
	// fallback, when the scoped key resolves to nothing. Marking it needed for
	// every surviving binding made a loser recreate a global entry the winner
	// had migrated away from, reinstating the un-scoped lookup path for that
	// credential.
	//
	// Excluding it is safe only because the scoped key above is guaranteed to
	// cover every binding the winner still carries: whichever call inserted that
	// entry, this reconciliation keeps it — released ones are restored, claimed
	// ones are not given back. Before both undo kinds were reconciled that
	// guarantee did not hold, and dropping the legacy key here would have left a
	// live credential resolving to nothing.
	return needed, nil
}

// excluding returns the keys not present in the set, preserving order.
func excluding(keys []string, set map[string]bool) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if !set[k] {
			out = append(out, k)
		}
	}
	return out
}

// intersecting returns the keys present in the set, preserving order.
func intersecting(keys []string, set map[string]bool) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if set[k] {
			out = append(out, k)
		}
	}
	return out
}

// restoreHandle puts a released handle key back during compensation.
//
// It is CONDITIONAL, for the same reason releaseClaims is: between the moment
// UpdateUser deleted the old key and the moment this rollback runs, another
// create or update can legitimately claim it — the key was genuinely free. An
// unconditional Put would overwrite that winner's claim and leave THEIR live
// record unreachable by its own unique handle, turning our failed update into
// somebody else's outage.
//
// A key that has been re-taken by ANOTHER user is therefore a compensation
// FAILURE, not a success: the caller is told the rollback was incomplete
// (IndexCompensationError) instead of silently trading its problem for another
// account's. A key re-taken by THIS user -- a concurrent update of the same
// record that kept the handle and re-inserted it after we released it -- is
// already in the state the restore exists to reach, and reporting it as
// reclaimed turned a lost withdrawal race into a spurious cleanup failure.
func (s *kvUserStore) restoreHandle(ctx context.Context, key string, idBytes []byte) error {
	holder, err := s.claimOrHolder(ctx, key, idBytes)
	if err != nil {
		return err
	}
	if holder != nil && !bytes.Equal(holder, idBytes) {
		return &HandleReclaimedError{Key: key}
	}
	return nil
}

// NormalizeEmail canonicalises an email login key. Addresses are compared
// case-insensitively, so the normalized form is what both the stored record and
// its index key carry: without this, "Op@x.com" and "op@x.com" occupy two index
// slots and become two accounts for one person — and either can then be
// registered by whoever asks second.
//
// Only case and surrounding space are normalized. No local-part rewriting (dot
// stripping, plus-tag removal): those rules are provider-specific, and applying
// them here would silently merge addresses that a provider treats as distinct.
func NormalizeEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

// NormalizeAuthMethods canonicalises a permitted-method set for WRITING:
// trimmed, lowercased, de-duplicated, first-seen order preserved, and every
// entry one of qrdb's built-in method tokens (auth.BuiltinAuthMethods). An
// entry outside them fails closed with *UnknownAuthMethodError.
//
// A user store validates against its NODE's vocabulary instead — the built-in
// tokens plus the names of the authenticators in that node's chain, supplied
// with WithAuthMethodVocabulary — so a policy may name a plugged-in method
// only on a node that can authenticate with it.
//
// Case IS folded because these are protocol names rather than minted
// identifiers — and a policy list in which "WebAuthn" and "webauthn" are two
// different permissions is a list that will eventually deny a method it meant
// to allow. An unknown token is refused for the same reason: "webauth"
// matches no authenticator, so a policy holding it silently refuses the method
// its author meant to allow.
//
// It validates a policy being written, never one already stored: a record
// written before the vocabulary was enforced reads back unchanged, and an
// update that does not replace the policy carries it along untouched.
func NormalizeAuthMethods(methods []string) ([]string, error) {
	return normalizeAuthMethods(methods, nil, nil)
}

// normalizeAuthMethods is NormalizeAuthMethods against a store's own
// vocabulary (known; nil means the built-in tokens) and with a keep-set: an
// entry outside the vocabulary is still accepted when the policy being
// replaced already held it. An admin editing a legacy policy may keep an entry
// the node no longer knows — dropping it silently would change what the
// account may do — but may not add a new one.
func normalizeAuthMethods(methods, keep []string, known func(string) bool) ([]string, error) {
	if known == nil {
		known = auth.IsBuiltinAuthMethod
	}
	out, err := dedupeTokens(methods, "authMethods", true)
	if err != nil {
		return nil, err
	}
	for i, m := range out {
		if known(m) || slices.ContainsFunc(keep, func(k string) bool {
			return auth.CanonicalAuthMethod(k) == m
		}) {
			continue
		}
		return nil, &UnknownAuthMethodError{Method: m, Index: i}
	}
	return out, nil
}

// dedupeTokens trims, optionally lowercases, and de-duplicates an opaque token
// list, refusing an entry that is empty once trimmed.
func dedupeTokens(in []string, field string, lower bool) ([]string, error) {
	if in == nil {
		return nil, nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for i, raw := range in {
		v := strings.TrimSpace(raw)
		if lower {
			v = strings.ToLower(v)
		}
		if v == "" {
			return nil, &ValidationError{
				Field:  field,
				Reason: "entry " + strconv.Itoa(i) + " must not be empty",
			}
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out, nil
}

// emailIndexKey builds the email secondary index key — the canonical login-key
// lookup. Tenant-scoped for the reason given on User.Email.
func emailIndexKey(tenantID, email string) string {
	return keyPrefixEmail + tenantID + "/" + NormalizeEmail(email)
}

// certThumbprintIndexKey builds the tenant-scoped mTLS SPKI-thumbprint
// secondary index key. Scoping by tenant prevents a thumbprint collision
// across tenants from resolving to the wrong identity: the same physical
// certificate (or a deliberately-crafted SPKI collision) bound in two tenants
// no longer shares one global index slot.
func certThumbprintIndexKey(tenantID, thumbprint string) string {
	return keyPrefixCertThumbprint + tenantID + "/" + thumbprint
}

// legacyCertThumbprintIndexKey builds the pre-tenant-scoping global index key.
// It is consulted only on the read path as a dual-read fallback so existing
// deployments keep resolving until the index is rewritten under the
// tenant-scoped key. New writes always use certThumbprintIndexKey.
func legacyCertThumbprintIndexKey(thumbprint string) string {
	return keyPrefixCertThumbprint + thumbprint
}
