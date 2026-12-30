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

package holds

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// maxRemoveAttempts bounds how often Remove reads a record again that changed
// under it.
const maxRemoveAttempts = 8

// errRecordChanging is why Remove gave up.
var errRecordChanging = errors.New("the record changed at every attempt")

// Store keeps the hold records in the system tenant's replicated store. They
// are there whatever the target is, and never in a tenant's own store: every
// member must be able to answer whether a target is held, including one that
// has no replica of that tenant's store or on which the tenant is sealed.
type Store struct {
	kv kvstore.AtomicKVStore
}

// NewStore returns the hold store over system, the system tenant's
// un-namespaced store.
func NewStore(system kvstore.AtomicKVStore) (*Store, error) {
	if system == nil {
		return nil, &StoreRequiredError{}
	}
	return &Store{kv: system}, nil
}

// PutIfAbsent writes r unless its source already holds its target. It reports
// whether it wrote: when a record stands, that record is left as it is, with
// its own reason, requester and time. After a *StoreError it is not known
// whether r was written.
func (s *Store) PutIfAbsent(ctx context.Context, r Record) (bool, error) {
	key, value, err := r.Encode()
	if err != nil {
		return false, err
	}
	stored, err := s.kv.PutIfAbsent(ctx, key, value)
	if err != nil {
		return false, &StoreError{Op: "put", Key: key, Err: err}
	}
	return stored, nil
}

// Get returns the hold id names, and whether it stands.
func (s *Store) Get(ctx context.Context, id ID) (Record, bool, error) {
	key, err := id.Key()
	if err != nil {
		return Record{}, false, err
	}
	value, err := s.kv.Get(ctx, key)
	if err != nil {
		return Record{}, false, &StoreError{Op: "get", Key: key, Err: err}
	}
	if value == nil {
		return Record{}, false, nil
	}
	r, err := Decode(key, value)
	if err != nil {
		return Record{}, false, err
	}
	return r, true, nil
}

// Remove deletes the hold id names, and no other source's hold on the target.
// It reports whether it deleted one: of two concurrent calls, one does. The
// record is not decoded, so its source can lift a hold that no longer reads.
// After a *StoreError it is not known whether the hold was deleted. A record
// that changes at every one of a fixed number of attempts is one.
func (s *Store) Remove(ctx context.Context, id ID) (bool, error) {
	key, err := id.Key()
	if err != nil {
		return false, err
	}
	for range maxRemoveAttempts {
		current, err := s.kv.Get(ctx, key)
		if err != nil {
			return false, &StoreError{Op: "get", Key: key, Err: err}
		}
		if current == nil {
			return false, nil
		}
		deleted, err := s.kv.CompareAndDelete(ctx, key, current)
		if err != nil {
			return false, &StoreError{Op: "delete", Key: key, Err: err}
		}
		if deleted {
			return true, nil
		}
		// The record changed after the read: read it again.
		if err := ctx.Err(); err != nil {
			return false, &StoreError{Op: "delete", Key: key, Err: err}
		}
	}
	return false, &StoreError{Op: "delete", Key: key, Err: errRecordChanging}
}

// StoreRequiredError reports a Store built without the store it keeps its
// records in.
type StoreRequiredError struct{}

func (e *StoreRequiredError) Error() string {
	return "holds: the system store is required"
}

// StoreError reports an operation the store under Store or View failed.
type StoreError struct {
	// Op is "put", "get", "delete", "list" or "watch".
	Op string
	// Key is the key, or for "list" and "watch" the prefix.
	Key string
	Err error
}

func (e *StoreError) Error() string {
	return "holds: " + e.Op + " " + e.Key + ": " + e.Err.Error()
}

func (e *StoreError) Unwrap() error { return e.Err }
