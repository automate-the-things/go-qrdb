// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package trusteddomain stores which tenant holds which trusted domain
// (docs/plans/2733.md, slice 1).
//
// An entry is one record per name in the replicated system store, so every
// node reads every entry, also while the tenant's own barrier is closed. The
// name is the key: a name has at most one record and so at most one tenant.
// The record holds the name and the tenant's id, nothing else about the
// tenant.
//
// The package checks no caller's permission and not that the tenant exists;
// both are the caller's to do. It says nothing about a name above or under one
// that another tenant holds: two such names are two entries.
package trusteddomain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jeremyhahn/go-qrdb/internal/domainname"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// keyPrefix is the keyspace of the entries: keyPrefix + <normalized name>. It
// is a sibling of the tenant records' "__sys:tenants/" and not a child, so a
// scan of the tenants never meets an entry.
const keyPrefix = "__sys:tenants-trusted-domains/"

// recordVersion is the version of the stored record. A later field that
// changes what an entry means (a suspended mark) takes a new version: a node
// that does not know it refuses the record instead of serving the entry
// without the mark.
const recordVersion = 1

// maxAttempts bounds how often Set and Remove start over because another
// writer changed the name between their read and their write.
const maxAttempts = 8

var (
	// ErrTenantRequired refuses a call that names no tenant.
	ErrTenantRequired = errors.New("a trusted domain needs a tenant")

	// ErrHeldByAnotherTenant refuses to set or remove a name that another
	// tenant holds. It does not say which tenant.
	ErrHeldByAnotherTenant = errors.New("the trusted domain is held by another tenant")

	// ErrNotFound reports that the store answered and holds no such entry. A
	// read that failed is a *StoreError and never this.
	ErrNotFound = errors.New("no such trusted domain")

	// ErrContended reports that other writers changed the name on every
	// attempt. The call wrote nothing.
	ErrContended = errors.New("the trusted domain kept changing")

	// ErrUnknownVersion refuses a stored record of a version this build does
	// not know.
	ErrUnknownVersion = errors.New("unknown trusted domain record version")

	// ErrCorruptRecord refuses a stored record that does not decode, or does
	// not belong to its key.
	ErrCorruptRecord = errors.New("corrupt trusted domain record")
)

// StoreError is a failed call to the store. After a failed write the outcome
// is unknown: the write may still have been applied. Setting a name again for
// the same tenant is safe.
type StoreError struct {
	Op  string
	Err error
}

func (e *StoreError) Error() string {
	return fmt.Sprintf("trusted domain store: %s: %v", e.Op, e.Err)
}

func (e *StoreError) Unwrap() error { return e.Err }

// Entry is one trusted domain and the tenant that holds it.
type Entry struct {
	// Name is the normal form domainname.Normalize gives.
	Name     string
	TenantID string
}

// record is an Entry as stored.
type record struct {
	Version  int    `json:"version"`
	Name     string `json:"name"`
	TenantID string `json:"tenant_id"`
}

// Store reads and writes the entries.
type Store struct {
	kv kvstore.AtomicKVStore
}

// New returns the entries in kv, the replicated system store. Its guarded
// writes must be decided where the change is applied and its reads must be
// linearizable, as service.KVService's are.
func New(kv kvstore.AtomicKVStore) *Store { return &Store{kv: kv} }

// Set gives name to tenantID. It succeeds when tenantID already holds the
// name, and then changes nothing. It refuses with domainname's errors, with
// ErrTenantRequired, and with ErrHeldByAnotherTenant. Of two tenants that set
// one name at once, one wins and the other is refused.
func (s *Store) Set(ctx context.Context, tenantID, name string) (Entry, error) {
	if tenantID == "" {
		return Entry{}, ErrTenantRequired
	}
	normal, err := domainname.Normalize(name)
	if err != nil {
		return Entry{}, err
	}
	entry := Entry{Name: normal, TenantID: tenantID}
	value, err := json.Marshal(record{Version: recordVersion, Name: normal, TenantID: tenantID})
	if err != nil {
		return Entry{}, &StoreError{Op: "encode", Err: err}
	}
	for range maxAttempts {
		stored, err := s.kv.PutIfAbsent(ctx, keyPrefix+normal, value)
		if err != nil {
			return Entry{}, &StoreError{Op: "set", Err: err}
		}
		if stored {
			return entry, nil
		}
		held, _, err := s.read(ctx, normal)
		if errors.Is(err, ErrNotFound) {
			// Removed since the write was declined: the name is free again.
			continue
		}
		if err != nil {
			return Entry{}, err
		}
		if held.TenantID != tenantID {
			return Entry{}, fmt.Errorf("%w: %q", ErrHeldByAnotherTenant, normal)
		}
		return held, nil
	}
	return Entry{}, fmt.Errorf("%w: %q", ErrContended, normal)
}

// Remove takes name from tenantID, and only while tenantID holds it: the store
// deletes exactly the record that was checked, or nothing. It refuses with
// ErrNotFound when no tenant holds the name and with ErrHeldByAnotherTenant
// when another does.
func (s *Store) Remove(ctx context.Context, tenantID, name string) error {
	if tenantID == "" {
		return ErrTenantRequired
	}
	normal, err := normalizeStored(name)
	if err != nil {
		return err
	}
	for range maxAttempts {
		held, value, err := s.read(ctx, normal)
		if err != nil {
			return err
		}
		if held.TenantID != tenantID {
			return fmt.Errorf("%w: %q", ErrHeldByAnotherTenant, normal)
		}
		deleted, err := s.kv.CompareAndDelete(ctx, keyPrefix+normal, value)
		if err != nil {
			return &StoreError{Op: "remove", Err: err}
		}
		if deleted {
			return nil
		}
	}
	return fmt.Errorf("%w: %q", ErrContended, normal)
}

// Get returns the entry of exactly name, or ErrNotFound.
func (s *Store) Get(ctx context.Context, name string) (Entry, error) {
	normal, err := normalizeStored(name)
	if err != nil {
		return Entry{}, err
	}
	entry, _, err := s.read(ctx, normal)
	return entry, err
}

// Match returns the entry that covers name: name itself or the longest name
// above it that a tenant holds, compared by whole domain components. It
// returns ErrNotFound when there is none. When a longer name cannot be read
// the answer is that error, not a shorter name's entry, which may belong to
// another tenant.
func (s *Store) Match(ctx context.Context, name string) (Entry, error) {
	normal, err := normalizeStored(name)
	if err != nil {
		return Entry{}, err
	}
	// A name of one component is never an entry.
	for candidate := normal; strings.Contains(candidate, "."); _, candidate, _ = strings.Cut(candidate, ".") {
		entry, _, err := s.read(ctx, candidate)
		if !errors.Is(err, ErrNotFound) {
			return entry, err
		}
	}
	return Entry{}, fmt.Errorf("%w: %q", ErrNotFound, normal)
}

// List returns the entries tenantID holds, sorted by name. One record that
// does not decode fails the list, because it may be one of the tenant's.
func (s *Store) List(ctx context.Context, tenantID string) ([]Entry, error) {
	if tenantID == "" {
		return nil, ErrTenantRequired
	}
	var entries []Entry
	var refused error
	err := s.kv.Scan(ctx, keyPrefix, func(key string, value []byte) error {
		entry, err := decode(strings.TrimPrefix(key, keyPrefix), value)
		if err != nil {
			refused = err
			return err
		}
		if entry.TenantID == tenantID {
			entries = append(entries, entry)
		}
		return nil
	})
	if refused != nil {
		return nil, refused
	}
	if err != nil {
		return nil, &StoreError{Op: "list", Err: err}
	}
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	return entries, nil
}

// read returns the entry of the normalized name and the bytes it is stored as.
func (s *Store) read(ctx context.Context, name string) (Entry, []byte, error) {
	value, err := s.kv.Get(ctx, keyPrefix+name)
	if err != nil {
		return Entry{}, nil, &StoreError{Op: "get", Err: err}
	}
	if value == nil {
		return Entry{}, nil, fmt.Errorf("%w: %q", ErrNotFound, name)
	}
	entry, err := decode(name, value)
	if err != nil {
		return Entry{}, nil, err
	}
	return entry, value, nil
}

// decode returns the entry stored as value under name. A record with a field
// this build does not know is refused: the field may limit the entry.
func decode(name string, value []byte) (Entry, error) {
	var versioned struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(value, &versioned); err != nil {
		return Entry{}, fmt.Errorf("%w: %q: %w", ErrCorruptRecord, name, err)
	}
	if versioned.Version != recordVersion {
		return Entry{}, fmt.Errorf("%w: %q: version %d", ErrUnknownVersion, name, versioned.Version)
	}
	var rec record
	dec := json.NewDecoder(bytes.NewReader(value))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return Entry{}, fmt.Errorf("%w: %q: %w", ErrCorruptRecord, name, err)
	}
	if rec.Name != name || rec.TenantID == "" {
		return Entry{}, fmt.Errorf("%w: %q: names domain %q and tenant %q", ErrCorruptRecord, name, rec.Name, rec.TenantID)
	}
	return Entry{Name: rec.Name, TenantID: rec.TenantID}, nil
}

// normalizeStored is domainname.Normalize for a name that is looked for and
// not set. It passes a top-level domain: the public suffix list grows with a
// build, and a name that an earlier build accepted must still be found and
// removed.
func normalizeStored(name string) (string, error) {
	normal, err := domainname.Normalize(name)
	if !errors.Is(err, domainname.ErrTopLevelDomain) {
		return normal, err
	}
	// No registry suffix reaches two components below another one, so this
	// name has the normal form that name was refused.
	const below = "a.a."
	normal, err = domainname.Normalize(below + name)
	if err != nil {
		return "", err
	}
	return strings.TrimPrefix(normal, below), nil
}
