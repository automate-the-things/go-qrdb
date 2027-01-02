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
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// rollbackTimeout bounds compensation after a failed create. It is short
// because the work is a few deletes against a store the caller was just
// talking to, and unbounded cleanup on a detached context
// would outlive the request that needed it.
const rollbackTimeout = 10 * time.Second

// reconcileTimeout bounds reconcileAmbiguousCreate's read-back after a
// PutAllIfAllUnchanged call whose outcome is unknown. Same reasoning as
// rollbackTimeout: the read-back deliberately outlives the request's own
// context (a done ctx is the common reason the outcome went unknown in the
// first place), so it needs a deadline of its own. It is also the default
// RETRY window: cmd/qrdbd's boot-time stores read via StaleRead (local
// applied state, not linearizable ReadIndex), so a proposal that committed
// but lost its response may not be locally visible for a brief window while
// apply catches up — see reconcileAmbiguousCreate's doc.
const reconcileTimeout = 5 * time.Second

// defaultReconcilePollInterval is the default spacing between
// reconcileAmbiguousCreate's retries. Short relative to reconcileTimeout: a
// real local-apply catch-up is expected to resolve in single-digit
// milliseconds, so this trades a few wasted reads for not adding meaningful
// latency to the (rare) ambiguous-outcome path.
const defaultReconcilePollInterval = 10 * time.Millisecond

// WithIdentityIndex gives a store built WithAtomicIdentity the index it reads a
// tenant's teardown fence from: a create in a tenant that can be deleted is
// refused once the tenant's teardown has begun. The store records no role id
// in the index and looks none up.
func WithIdentityIndex(index tenant.IdentityIndex) Option {
	return func(s *kvRoleStore) { s.identity = index }
}

// WithReconcilePolling overrides reconcileAmbiguousCreate's poll interval
// and total retry window (both default from defaultReconcilePollInterval and
// reconcileTimeout when left zero). Exists for tests that deliberately model
// a write that will NEVER appear (a genuinely failed proposal, not a
// StaleRead visibility lag) and would otherwise have to wait out the full
// production window to observe the failure path. Production callers have no
// reason to set this.
func WithReconcilePolling(interval, window time.Duration) Option {
	return func(s *kvRoleStore) {
		s.reconcilePollInterval = interval
		s.reconcileWindow = window
	}
}

// WithAtomicIdentity makes CreateRole commit the primary record, the tenant
// index and the name index as one guarded batch (see createRoleAtomic) that is
// also guarded by the teardown fence of the role's tenant. A Raft leadership
// change therefore leaves everything or nothing (go-qrdb#555).
//
// It asserts that the store this option is applied to and the store of the
// index given to WithIdentityIndex are the SAME physical store: a fence read
// from one and guarded in the other would guard a key nobody writes. NewStore
// cannot compare the two, so the precondition is documented rather than
// checked. A boot-time composer that builds both over one namespaced KVStore
// may set it, and so may routingRoleService for the system tenant, which has
// no teardown fence.
//
// Without an index a create in a tenant that can be deleted is refused with
// tenant.ErrIdentityFenceUnavailable. NewStore refuses construction unless the
// store implements kvstore.MultiGuardedBatchKVStore; see its doc.
func WithAtomicIdentity() Option {
	return func(s *kvRoleStore) { s.atomicIdentity = true }
}

// rollbackFailedCreate undoes a create that failed partway: it removes the keys
// the create actually wrote. A primary record left behind would refuse the
// retry of a caller-supplied id.
//
// Two properties, each of which a simpler version got wrong:
//
//   - ONLY KEYS THIS CALL WROTE. Deleting the full possible key set looks
//     safe because every key was verified free before the first write, and is
//     not: the NAME key is shared by value, so two concurrent creates of the
//     same name in one tenant can both pass the uniqueness check, and the one
//     that fails would delete the winner's index entry. The name key is
//     therefore never in written: CreateRole claims it with PutIfAbsent and
//     releaseClaims gives it back only while it still holds this create's id.
//     The id-bearing keys cannot collide that way, but tracking what was
//     written costs nothing and removes the reasoning entirely.
//   - SECONDARY INDEXES BEFORE THE PRIMARY, for the reason DeleteRole
//     removes it last: while the primary exists the record is still findable,
//     so a later delete can finish the cleanup. Removing it first and then
//     failing strands whatever is left.
func (s *kvRoleStore) rollbackFailedCreate(ctx context.Context, written []string, id, tenantID string) {
	// Compensation runs on a context detached from the caller's cancellation.
	// The failure being compensated is often a timeout or a cancelled request,
	// and cleanup issued on that same context fails immediately at every step
	// — leaving exactly the records this exists to remove. Values are
	// preserved, so routing and audit still see what they need.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()

	for _, key := range written {
		if err := s.store.Delete(cleanupCtx, key); err != nil {
			s.emitAudit(cleanupCtx, "create_rollback_incomplete", "role:"+id, map[string]any{
				"tenantID": tenantID,
				"key":      key,
				"error":    err.Error(),
			})
		}
	}
}
