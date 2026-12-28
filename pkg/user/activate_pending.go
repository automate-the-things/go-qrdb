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
	"encoding/json"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

var _ PendingActivator = (*kvUserStore)(nil)

// ActivatePending implements PendingActivator: it moves a PENDING account to
// active in one commit conditional on the record it read (go-qrdb#1765). Any
// other lifecycle is refused with *AccountNotPendingError and nothing is
// written; a lost commit re-reads, so a transition committed between the read
// and the write is refused on the re-read rather than overwritten.
func (s *kvUserStore) ActivatePending(ctx context.Context, userID uint64) (*User, error) {
	if _, ok := s.store.(kvstore.AtomicKVStore); !ok {
		return nil, &StoreError{Op: "activate_pending", Detail: "conditional commit", Err: ErrStoreNotAtomic}
	}
	if userID == 0 {
		return nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}

	var lastConflict error
	for attempt := 0; attempt < certBindingMutationAttempts; attempt++ {
		base, err := s.store.Get(ctx, primaryKey(userID))
		if err != nil {
			return nil, &StoreError{Op: "activate_pending", Detail: "primary lookup", Err: err}
		}
		if base == nil {
			return nil, &UserNotFoundError{ID: userID}
		}
		existing := &User{}
		if uerr := json.Unmarshal(base, existing); uerr != nil {
			return nil, &StoreError{Op: "activate_pending", Detail: "unmarshal", Err: uerr}
		}
		if existing.Lifecycle != LifecyclePending {
			return nil, &AccountNotPendingError{ID: existing.ID, Lifecycle: string(existing.Lifecycle)}
		}

		updated, uerr := s.updateUserAt(ctx, &UpdateUserRequest{
			ID:        userID,
			Lifecycle: LifecycleActive,
		}, base)
		if uerr == nil {
			s.emitActivatePending(ctx, updated)
			return updated, nil
		}
		var lost *ConcurrentUpdateError
		if !errors.As(uerr, &lost) {
			return nil, uerr
		}
		lastConflict = uerr
	}

	// Exhausted the bound. The write that won the last CAS may have been a
	// lifecycle transition (a disable or a delete): re-read once and refuse
	// with the class the record now warrants. Only a record still pending
	// reports the conflict. Never a false activation either way.
	final, err := s.store.Get(ctx, primaryKey(userID))
	if err != nil {
		return nil, &StoreError{Op: "activate_pending", Detail: "primary lookup", Err: err}
	}
	if final == nil {
		return nil, &UserNotFoundError{ID: userID}
	}
	current := &User{}
	if uerr := json.Unmarshal(final, current); uerr != nil {
		return nil, &StoreError{Op: "activate_pending", Detail: "unmarshal", Err: uerr}
	}
	if current.Lifecycle != LifecyclePending {
		return nil, &AccountNotPendingError{ID: current.ID, Lifecycle: string(current.Lifecycle)}
	}
	return nil, lastConflict
}

// emitActivatePending records the committed activation of a pending account.
func (s *kvUserStore) emitActivatePending(ctx context.Context, active *User) {
	s.emitAudit(ctx, "activate_pending", active.ID, map[string]any{
		"username": active.Username,
		"tenantID": active.TenantID,
	})
}

// ActivatePendingOn runs svc's ActivatePending: the entry every transport's
// authenticated activation handler calls (go-qrdb#1765), so each answers the
// same way for a user service that cannot activate. A svc that is not a
// PendingActivator is refused with ErrActivationUnsupported and nothing is
// written.
func ActivatePendingOn(ctx context.Context, svc UserServicer, userID uint64) (*User, error) {
	activator, ok := svc.(PendingActivator)
	if !ok {
		return nil, &StoreError{Op: "activate_pending", Detail: "user service", Err: ErrActivationUnsupported}
	}
	return activator.ActivatePending(ctx, userID)
}
