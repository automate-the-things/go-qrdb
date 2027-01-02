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
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Reader is the read side of the store a user's factors are kept in.
type Reader interface {
	// Get returns the value stored under key, and (nil, nil) when there is
	// none. Any other failure is an error, never an absent key.
	Get(ctx context.Context, key string) ([]byte, error)
	// List returns the keys that start with prefix.
	List(ctx context.Context, prefix string) ([]string, error)
}

// Set is the stored factor-set record of one user.
type Set struct {
	// Version moves on every committed membership change.
	Version uint64 `json:"version"`
	// Active maps each active factor id to its type.
	Active map[string]auth.AuthFactorType `json:"active,omitempty"`
	// Sealed marks a set a purge has closed: the user's account is being
	// deleted, and no factor may be enrolled or rotated in for it again.
	Sealed bool `json:"sealed,omitempty"`
}

// ErrSetSealed is the sentinel *SetSealedError unwraps to.
var ErrSetSealed = errors.New("service: factor set sealed")

// SetSealedError refuses a change to the factor set of a user whose factors
// have been purged because the account is being deleted. Nothing was written.
type SetSealedError struct {
	// UserID is the user whose factor set is sealed.
	UserID uint64
}

// Error implements error.
func (e *SetSealedError) Error() string {
	return "service: factor set of user " + strconv.FormatUint(e.UserID, 10) + " is sealed: the account is being deleted"
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *SetSealedError) Unwrap() error { return ErrSetSealed }

// SetDecodeError is returned when a stored record the factor-set decision
// depends on cannot be decoded. The decision fails closed: a record whose type
// cannot be read cannot be shown not to satisfy a condition.
type SetDecodeError struct {
	// Key is the record that failed to decode.
	Key string
	// Err is the decode failure.
	Err error
}

// Error implements error.
func (e *SetDecodeError) Error() string {
	return "service: decode " + e.Key + ": " + e.Err.Error()
}

// Unwrap returns the decode failure.
func (e *SetDecodeError) Unwrap() error { return e.Err }

// ReadSet returns userID's stored factor-set record and the exact bytes it was
// decoded from, which a commit guards on. raw is nil when no record exists;
// the set is then version 0 with no committed ids.
func ReadSet(ctx context.Context, r Reader, userID uint64) (set *Set, raw []byte, err error) {
	key := SetKey(userID)
	raw, err = r.Get(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	set = &Set{}
	if len(raw) == 0 {
		return set, nil, nil
	}
	if err := json.Unmarshal(raw, set); err != nil {
		return nil, nil, &SetDecodeError{Key: key, Err: err}
	}
	return set, raw, nil
}

// LiveSet narrows set.Active to the factors of userID active at now: every
// committed id and every id the user index names, each kept only when its
// primary record exists, belongs to userID, is not revoked and has not expired
// at now. A read failure fails the call; it never counts as "inactive".
func LiveSet(ctx context.Context, r Reader, userID uint64, set *Set, now time.Time) error {
	prefix := UserIndexPrefix(userID)
	keys, err := r.List(ctx, prefix)
	if err != nil {
		return err
	}
	ids := make(map[string]struct{}, len(set.Active)+len(keys))
	for id := range set.Active {
		ids[id] = struct{}{}
	}
	for _, k := range keys {
		ids[strings.TrimPrefix(k, prefix)] = struct{}{}
	}
	live := make(map[string]auth.AuthFactorType, len(ids))
	for id := range ids {
		key := PrimaryKey(id)
		raw, err := r.Get(ctx, key)
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			continue
		}
		var f auth.AuthFactor
		if err := json.Unmarshal(raw, &f); err != nil {
			return &SetDecodeError{Key: key, Err: err}
		}
		if f.UserID == userID && f.IsActive() && !f.IsExpired(now) {
			live[id] = f.Type
		}
	}
	set.Active = live
	return nil
}

// CheckCondition evaluates cond against the live set an add of a factorType
// factor for userID is being decided on.
func CheckCondition(set *Set, userID uint64, factorType auth.AuthFactorType, cond auth.FactorAddCondition) error {
	if cond.ExpectedVersion != nil && *cond.ExpectedVersion != set.Version {
		return &auth.FactorConditionFailedError{
			UserID:          userID,
			Type:            factorType,
			Condition:       auth.FactorConditionExpectedVersion,
			ExpectedVersion: *cond.ExpectedVersion,
			CurrentVersion:  set.Version,
		}
	}
	if cond.NoActiveOfType {
		// Sorted so the factor a refusal names does not depend on map order.
		for _, id := range slices.Sorted(maps.Keys(set.Active)) {
			if set.Active[id] == factorType {
				return &auth.FactorConditionFailedError{
					UserID:           userID,
					Type:             factorType,
					Condition:        auth.FactorConditionNoActiveOfType,
					CurrentVersion:   set.Version,
					ExistingFactorID: id,
				}
			}
		}
	}
	return nil
}
