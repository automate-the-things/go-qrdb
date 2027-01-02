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
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// WithIdentityIndex gives a store built WithAtomicIdentity the index whose
// teardown fence guards a deletable tenant's create: a teardown that ran since
// the fence was read refuses the batch (tenant.ClaimFenceGuards). The store
// records no id in the index and reads none from it, because an id is looked
// up in its own tenant's store. The system tenant is never torn down and needs
// no index.
func WithIdentityIndex(index tenant.IdentityIndex) Option {
	return func(s *kvUserStore) { s.identity = index }
}

// WithAtomicIdentity switches CreateUser to commit the primary record and
// every secondary index (tenant, username, and email when present) as one
// guarded batch (see createUserAtomic) instead of the default sequence, which
// a Raft leadership change can interrupt between any two steps (go-qrdb#555).
//
// The batch guards on EVERY uniqueness key the create touches: the primary
// record's key (the generated id), the username index, and the email index
// when the request has one, using kvstore.MultiGuardedBatchKVStore. Guarding
// the username alone is not enough: two independently seeded nodes racing to
// create the same bootstrap account can repeat an id under a different, unused
// username, and the batch would overwrite the existing record.
//
// On a guard failure, CreateUser reads back the occupied key to report the
// SAME typed error the sequential path reports (UsernameExistsError,
// EmailExistsError, UserIDExistsError).
//
// The store must implement kvstore.MultiGuardedBatchKVStore (see NewStore). A
// store that creates users of a deletable tenant also needs WithIdentityIndex,
// over the same physical store, for the teardown fence; without it such a
// create is refused with tenant.ErrIdentityFenceUnavailable.
func WithAtomicIdentity() Option {
	return func(s *kvUserStore) { s.atomicIdentity = true }
}

// WithReconcilePolling overrides reconcileAmbiguousCreate's poll interval
// and total retry window (both default from defaultReconcilePollInterval and
// reconcileTimeout when left zero). See pkg/role's identical option for the
// full reasoning; this is its pkg/user sibling. Production callers have no
// reason to set this.
func WithReconcilePolling(interval, window time.Duration) Option {
	return func(s *kvUserStore) {
		s.reconcilePollInterval = interval
		s.reconcileWindow = window
	}
}

// rollbackTimeout bounds compensation after a failed create. See the role
// store's equivalent: short, because the work is a few deletes
// against a store the caller was just talking to.
const rollbackTimeout = 10 * time.Second

// rollbackFailedCreate undoes a create that failed partway: the keys it
// actually wrote. See the equivalent in pkg/role for the two properties this
// shape exists to satisfy: only keys THIS call wrote, and secondary indexes
// before the primary.
//
// A create failing on its second write otherwise leaves an orphan primary
// record that no retry and no delete can reach, because the username index
// the retry keys on was never written.
func (s *kvUserStore) rollbackFailedCreate(ctx context.Context, written []string, id uint64, tenantID string) {
	// Detached from the caller's cancellation: the failure being compensated
	// is often a timeout, and cleanup on that same context fails at every
	// step.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()

	for _, key := range written {
		if err := s.store.Delete(cleanupCtx, key); err != nil {
			s.emitAudit(cleanupCtx, "create_rollback_incomplete", id, map[string]any{
				"tenantID": tenantID,
				"key":      key,
				"error":    err.Error(),
			})
		}
	}
}
