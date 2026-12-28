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

package factorrecord

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// Plan is one attempt of a factor write: the multi-guarded batch to propose
// and what the caller learns once it applies.
type Plan struct {
	// Factor is the factor the plan enrolls or retires, as read or passed in.
	Factor *auth.AuthFactor
	// Guards names every record a decision of the plan was taken on, as read.
	Guards []kvstore.Guard
	// Writes is what the batch writes.
	Writes []kvstore.KV
	// SetVersion is the factor-set version the batch writes.
	SetVersion uint64
	// Last reports that the plan retires the user's last active factor. A
	// plan for a purge user never reports it.
	Last bool
}

// PlanEnrollment plans the commit of factor, whose primary record the caller
// has already written as data: its user's factor set naming it and its index
// entries, in one batch. The batch is guarded on the set the decision was made
// against, on the primary still holding data and on every index entry being
// absent. PlanDelete plans over the same primary and set, so an enrollment and
// a delete serialise: a delete that lands first leaves the enrollment refused
// with no index entry written, and one that lands after removes the entries
// the enrollment wrote.
//
// A non-nil cond is decided on the live set the plan guards, live at now. An
// index entry an expired factor holds is still claimed. The call returns
// *auth.FactorNotFoundError when the primary no longer holds data,
// *auth.FactorAlreadyExistsError when an index entry is claimed,
// *SetSealedError when the set is sealed and *auth.FactorConditionFailedError
// when cond does not hold.
func PlanEnrollment(ctx context.Context, r Reader, factor *auth.AuthFactor, data []byte, cond *auth.FactorAddCondition, now time.Time) (*Plan, error) {
	primary := PrimaryKey(factor.ID)
	raw, err := r.Get(ctx, primary)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(raw, data) {
		return nil, &auth.FactorNotFoundError{FactorID: factor.ID}
	}
	indexKeys := IndexKeys(factor)
	for _, key := range indexKeys {
		owner, err := r.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if len(owner) > 0 {
			return nil, &auth.FactorAlreadyExistsError{Type: factor.Type, FactorID: string(owner)}
		}
	}

	set, setRaw, err := ReadSet(ctx, r, factor.UserID)
	if err != nil {
		return nil, err
	}
	if set.Sealed {
		return nil, &SetSealedError{UserID: factor.UserID}
	}
	if err := LiveSet(ctx, r, factor.UserID, set, now); err != nil {
		return nil, err
	}
	if cond != nil {
		if err := CheckCondition(set, factor.UserID, factor.Type, *cond); err != nil {
			return nil, err
		}
	}
	set.Active[factor.ID] = factor.Type
	next, err := advance(set)
	if err != nil {
		return nil, err
	}

	setKey := SetKey(factor.UserID)
	plan := &Plan{
		Factor:     factor,
		Guards:     []kvstore.Guard{{Key: setKey, Value: setRaw}, {Key: primary, Value: data}},
		Writes:     []kvstore.KV{{Key: setKey, Value: next}},
		SetVersion: set.Version,
	}
	for _, key := range indexKeys {
		plan.Guards = append(plan.Guards, kvstore.Guard{Key: key})
		plan.Writes = append(plan.Writes, kvstore.KV{Key: key, Value: []byte(factor.ID)})
	}
	return plan, nil
}

// PlanRemoval plans the part of the batch a revocation and a delete share:
// guarded on the factor's primary and its user's factor set as read, and
// writing the set one version later without the factor. The caller adds the
// write that retires the primary itself.
//
// With no purge user (zero) it refuses a factor that is absent or expired at now
// (*auth.FactorNotFoundError), revoked (*auth.FactorRevokedError) or, without
// force, the user's last active one (*auth.LastFactorError). A non-zero
// purgeUser is the account deletion's variant: the factor must belong to
// purgeUser, and a revoked factor, an expired one or the last active one is
// planned rather than refused. Such a plan never reports Last, so the user's
// state is left to the account deletion it is part of. A sealed set does not
// refuse a removal.
func PlanRemoval(ctx context.Context, r Reader, factorID string, force bool, purgeUser uint64, now time.Time) (*Plan, error) {
	key := PrimaryKey(factorID)
	raw, err := r.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, &auth.FactorNotFoundError{FactorID: factorID}
	}
	var factor auth.AuthFactor
	if err := json.Unmarshal(raw, &factor); err != nil {
		return nil, &auth.InvalidFactorError{Reason: "unmarshal: " + err.Error()}
	}
	switch {
	case purgeUser != 0 && factor.UserID != purgeUser, purgeUser == 0 && factor.IsExpired(now):
		return nil, &auth.FactorNotFoundError{FactorID: factorID}
	case purgeUser == 0 && factor.RevokedAt != nil:
		return nil, &auth.FactorRevokedError{FactorID: factorID}
	}

	set, setRaw, err := ReadSet(ctx, r, factor.UserID)
	if err != nil {
		return nil, err
	}
	if err := LiveSet(ctx, r, factor.UserID, set, now); err != nil {
		return nil, err
	}
	_, counted := set.Active[factorID]
	last := purgeUser == 0 && counted && len(set.Active) <= 1
	if last && !force {
		return nil, &auth.LastFactorError{UserID: factor.UserID, FactorID: factorID}
	}
	delete(set.Active, factorID)
	next, err := advance(set)
	if err != nil {
		return nil, err
	}

	setKey := SetKey(factor.UserID)
	return &Plan{
		Factor:     &factor,
		Guards:     []kvstore.Guard{{Key: key, Value: raw}, {Key: setKey, Value: setRaw}},
		Writes:     []kvstore.KV{{Key: setKey, Value: next}},
		SetVersion: set.Version,
		Last:       last,
	}, nil
}

// PlanDelete plans the hard delete of a factor: PlanRemoval's batch, deleting
// the primary and every index entry that still names the factor, each guarded
// on the value read.
func PlanDelete(ctx context.Context, r Reader, factorID string, force bool, purgeUser uint64, now time.Time) (*Plan, error) {
	plan, err := PlanRemoval(ctx, r, factorID, force, purgeUser, now)
	if err != nil {
		return nil, err
	}
	plan.Writes = append(plan.Writes, kvstore.KV{Key: PrimaryKey(factorID), Delete: true})
	for _, key := range IndexKeys(plan.Factor) {
		value, err := r.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if len(value) == 0 {
			value = nil
		}
		plan.Guards = append(plan.Guards, kvstore.Guard{Key: key, Value: value})
		if string(value) == factorID {
			plan.Writes = append(plan.Writes, kvstore.KV{Key: key, Delete: true})
		}
	}
	return plan, nil
}

// advance moves set one version on and returns the bytes to store.
func advance(set *Set) ([]byte, error) {
	set.Version++
	next, err := json.Marshal(set)
	if err != nil {
		return nil, &auth.InvalidFactorError{Reason: "marshal factor set: " + err.Error()}
	}
	return next, nil
}
