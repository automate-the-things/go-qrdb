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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// PendingActivation is the activation of a pending account, built and not yet
// committed. Pending, User, Guard and Write all come from one read of the
// primary record, so a check made on Pending holds for exactly the version the
// commit is guarded on.
type PendingActivation struct {
	// Pending is the record as stored, decoded from the bytes in Guard.
	Pending *User

	// User is the record Write stores: Pending, active.
	User *User

	// Guard is the primary record at the bytes read. A batch carrying it
	// applies only while the account is still that version.
	Guard kvstore.Guard

	// Write is the primary record's new value.
	Write kvstore.KV
}

// PendingActivationPreparer builds the activation of a pending account without
// committing it, for a caller that joins the write to writes of its own in one
// guarded batch.
type PendingActivationPreparer interface {
	// PrepareActivation reads the account's record once and returns the
	// write that activates it, guarded on the bytes read. It writes nothing.
	// A lifecycle other than pending is refused with *AccountNotPendingError.
	PrepareActivation(ctx context.Context, userID uint64) (*PendingActivation, error)

	// ActivationCommitted leaves the audit records of an activation the
	// caller has committed: those ActivatePending leaves after its commit.
	ActivationCommitted(ctx context.Context, activation *PendingActivation)
}

var _ PendingActivationPreparer = (*kvUserStore)(nil)

// PrepareActivation implements PendingActivationPreparer. The active record is
// built by the code that builds every update, so it is the record
// ActivatePending would commit.
func (s *kvUserStore) PrepareActivation(ctx context.Context, userID uint64) (*PendingActivation, error) {
	if userID == 0 {
		return nil, &ValidationError{Field: "id", Reason: "must not be zero"}
	}
	key := PrimaryRecordKey(userID)
	base, err := s.store.Get(ctx, key)
	if err != nil {
		return nil, &StoreError{Op: "prepare_activation", Detail: "primary lookup", Err: err}
	}
	if base == nil {
		return nil, &UserNotFoundError{ID: userID}
	}
	pending := &User{}
	if uerr := json.Unmarshal(base, pending); uerr != nil {
		return nil, &StoreError{Op: "prepare_activation", Detail: "unmarshal", Err: uerr}
	}
	if pending.Lifecycle != LifecyclePending {
		return nil, &AccountNotPendingError{ID: pending.ID, Lifecycle: string(pending.Lifecycle)}
	}

	// A request that moves the lifecycle alone touches no index, so building
	// it writes nothing and leaves nothing to compensate.
	built := &userUpdate{}
	if berr := s.buildUserUpdate(ctx, &UpdateUserRequest{ID: userID, Lifecycle: LifecycleActive}, base, built); berr != nil {
		return nil, berr
	}
	return &PendingActivation{
		Pending: pending,
		User:    built.next,
		Guard:   kvstore.Guard{Key: key, Value: base},
		Write:   kvstore.KV{Key: key, Value: built.data},
	}, nil
}

// ActivationCommitted implements PendingActivationPreparer.
func (s *kvUserStore) ActivationCommitted(ctx context.Context, activation *PendingActivation) {
	s.updateCommitted(ctx, activation.Pending, activation.User, updateChanges{lifecycle: true})
	s.emitActivatePending(ctx, activation.User)
}
