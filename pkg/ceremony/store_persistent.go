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

package ceremony

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// officerRegistryPrefix is the storage key prefix under which persistent
// officer enrollment records are stored. The barrier transparently
// encrypts every value written under this prefix.
const officerRegistryPrefix = "ceremony/officers/"

// PersistentOfficer is the public, stable record persisted for each share
// holder — Security Officer or key custodian — of one barrier scope. It holds
// only public material: the issued certificate, the envelope recipient key
// and each enrolled factor's public credential. No share, envelope or private
// key is ever part of it.
type PersistentOfficer struct {
	// Username is the unique identifier for the holder within its scope.
	Username string `json:"username"`

	// Role is the holder's policy role (so or custodian).
	Role seal.HolderRole `json:"role"`

	// CertPEM is the certificate the ceremony CA issued to the holder.
	CertPEM string `json:"cert_pem"`

	// CertThumbprint is the lowercase hex SHA-256 of the certificate DER.
	CertThumbprint string `json:"cert_thumbprint"`

	// PubKeyPEM is the certificate's SPKI public key, PEM encoded.
	PubKeyPEM string `json:"pubkey_pem"`

	// EncryptionKEM names the HPKE suite of the envelope recipient key.
	EncryptionKEM string `json:"encryption_kem"`

	// EncryptionKey is the envelope recipient public key in that suite's
	// encoding. Each share is sealed to it.
	EncryptionKey []byte `json:"encryption_key"`

	// Factors is every factor the holder enrolled, "mtls" first.
	Factors []seal.RosterFactor `json:"factors"`

	// Designated names the factor admitted under the designated policy.
	Designated string `json:"designated"`

	// ShareIndex is the 1-based share index of the last distribution to the
	// holder; zero until the holder first receives a share.
	ShareIndex int `json:"share_index,omitempty"`

	// Distribution identifies the distribution ShareIndex belongs to.
	Distribution string `json:"distribution,omitempty"`

	// EnrolledAt is the UTC timestamp when the holder was enrolled.
	EnrolledAt time.Time `json:"enrolled_at"`

	// ClaimedAt is the UTC timestamp when the holder claimed their current
	// share envelope. Zero value when not yet claimed.
	ClaimedAt time.Time `json:"claimed_at,omitempty"`
}

// OfficerRegistry persists officer enrollment records behind the data-plane
// storage barrier. All writes go through a seal.StorageBackend, which
// encrypts values transparently. Reads return ErrSealed when the barrier
// is sealed.
//
// The registry is concurrent-safe: a single sync.RWMutex guards an
// in-memory cache that is hydrated from the backend via Reload. Save,
// Load, ListAll, and MarkClaimed update both the cache and the backend
// atomically under the write lock.
type OfficerRegistry struct {
	mu      sync.RWMutex
	backend seal.StorageBackend
	cache   map[string]*PersistentOfficer
	// prefix is the storage key prefix under which records are persisted.
	// Defaults to officerRegistryPrefix for the system barrier; scoped
	// registries (tenant, recovery) use BarrierScope.StoragePrefix().
	prefix string
}

// NewOfficerRegistry creates a new OfficerRegistry backed by the given
// storage backend using the default system-barrier prefix. The backend MUST
// be a *seal.StorageBarrier (or any other backend that enforces sealed-state
// semantics) so that records are encrypted at rest and unavailable while sealed.
//
// Returns ErrNilStore if backend is nil.
func NewOfficerRegistry(backend seal.StorageBackend) (*OfficerRegistry, error) {
	if backend == nil {
		return nil, ErrNilStore
	}
	return &OfficerRegistry{
		backend: backend,
		cache:   make(map[string]*PersistentOfficer),
		prefix:  officerRegistryPrefix,
	}, nil
}

// NewScopedOfficerRegistry creates an OfficerRegistry scoped to the given
// BarrierScope. The scope determines the storage prefix and therefore the
// namespace isolation between system, tenant, and recovery officer sets.
//
// Returns ErrNilStore if backend is nil.
func NewScopedOfficerRegistry(backend seal.StorageBackend, scope BarrierScope) (*OfficerRegistry, error) {
	if backend == nil {
		return nil, ErrNilStore
	}
	return &OfficerRegistry{
		backend: backend,
		cache:   make(map[string]*PersistentOfficer),
		prefix:  scope.StoragePrefix(),
	}, nil
}

// rebind points the registry at backend, keeping its cache.
func (r *OfficerRegistry) rebind(backend seal.StorageBackend) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.backend = backend
}

// Save persists the officer record. If a record with the same Username
// already exists, it is overwritten. If EnrolledAt is the zero value,
// the current UTC time is recorded.
//
// Returns ErrSealed if the underlying barrier is sealed; the error is
// surfaced verbatim from the backend.
func (r *OfficerRegistry) Save(ctx context.Context, officer *PersistentOfficer) error {
	if officer == nil {
		return ErrInvalidOfficerRecord
	}
	if officer.Username == "" {
		return ErrMissingUsername
	}

	// Normalize timestamp.
	if officer.EnrolledAt.IsZero() {
		officer.EnrolledAt = time.Now().UTC()
	} else {
		officer.EnrolledAt = officer.EnrolledAt.UTC()
	}
	if !officer.ClaimedAt.IsZero() {
		officer.ClaimedAt = officer.ClaimedAt.UTC()
	}

	blob, err := json.Marshal(officer)
	if err != nil {
		return &OfficerRegistryError{Op: "marshal", Err: err}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if err := r.backend.Put(ctx, r.officerKey(officer.Username), blob); err != nil {
		return err
	}

	// Cache a defensive copy so callers cannot mutate the shared instance.
	cp := *officer
	r.cache[officer.Username] = &cp
	return nil
}

// Load retrieves the officer record for the given username. The returned
// pointer references a fresh copy; callers may mutate it safely.
//
// Returns ErrUserNotFound if no record exists, or ErrSealed if the
// underlying barrier is sealed.
func (r *OfficerRegistry) Load(ctx context.Context, username string) (*PersistentOfficer, error) {
	if username == "" {
		return nil, ErrMissingUsername
	}

	// Fast-path: cache hit.
	r.mu.RLock()
	if cached, ok := r.cache[username]; ok {
		cp := *cached
		r.mu.RUnlock()
		return &cp, nil
	}
	r.mu.RUnlock()

	// Fall through to backend.
	blob, err := r.backend.Get(ctx, r.officerKey(username))
	if err != nil {
		if errors.Is(err, seal.ErrSecretNotFound) {
			return nil, ErrUserNotFound
		}
		return nil, err
	}

	var officer PersistentOfficer
	if err := json.Unmarshal(blob, &officer); err != nil {
		return nil, &OfficerRegistryError{Op: "unmarshal", Err: err}
	}

	// Repopulate the cache opportunistically.
	r.mu.Lock()
	cp := officer
	r.cache[username] = &cp
	r.mu.Unlock()

	return &officer, nil
}

// ListAll returns every persistent officer record currently in storage,
// sorted by enrollment timestamp (oldest first; ties broken by username).
// Returns ErrSealed if the underlying barrier is sealed.
//
// The list is always served from the backend so that callers see the
// authoritative state — the cache is updated as a side effect.
func (r *OfficerRegistry) ListAll(ctx context.Context) ([]*PersistentOfficer, error) {
	keys, err := r.backend.List(ctx, r.prefix)
	if err != nil {
		return nil, err
	}

	out := make([]*PersistentOfficer, 0, len(keys))
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, k := range keys {
		username := strings.TrimPrefix(k, r.prefix)
		blob, getErr := r.backend.Get(ctx, k)
		if getErr != nil {
			return nil, getErr
		}
		var officer PersistentOfficer
		if err := json.Unmarshal(blob, &officer); err != nil {
			return nil, &OfficerRegistryError{Op: "unmarshal", Err: err}
		}
		// Defensive: backfill the username from the key in case the
		// payload was corrupted (best-effort consistency).
		if officer.Username == "" {
			officer.Username = username
		}
		cp := officer
		r.cache[officer.Username] = &cp
		out = append(out, &officer)
	}

	sortOfficersByEnrolledAt(out)
	return out, nil
}

// Delete removes the named holder's record. A holder that does not exist is
// not an error. Callers delete only while the barrier is unsealed (a rekey
// always is).
func (r *OfficerRegistry) Delete(ctx context.Context, username string) error {
	if username == "" {
		return ErrMissingUsername
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.backend.Delete(ctx, r.officerKey(username)); err != nil && !errors.Is(err, seal.ErrSecretNotFound) {
		return err
	}
	delete(r.cache, username)
	return nil
}

// cacheOnly records officer in the in-memory cache without persisting it.
// It is used while the backing barrier is sealed; the holder scope's sync
// persists the cache once the barrier is unsealed.
func (r *OfficerRegistry) cacheOnly(officer *PersistentOfficer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := *officer
	r.cache[officer.Username] = &cp
}

// evict drops username's cached record without touching the backend.
func (r *OfficerRegistry) evict(username string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.cache, username)
}

// cached returns a copy of username's cached record, without consulting the
// backend.
func (r *OfficerRegistry) cached(username string) (*PersistentOfficer, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, ok := r.cache[username]
	if !ok {
		return nil, false
	}
	cp := *rec
	return &cp, true
}

// reconcile writes officer, a record cached while the barrier was sealed, to
// the backend without ever overwriting a persisted holder:
//
//   - absent from storage: it is written;
//   - persisted with the same identity (certificate, signing key and
//     envelope key): the persisted record stands, and only a claim recorded
//     while sealed for the same distribution is carried onto it;
//   - persisted with a different identity: *HolderRecordConflictError, and
//     storage is left as it was.
//
// A read that fails for any other reason than "not found" is returned.
func (r *OfficerRegistry) reconcile(ctx context.Context, officer *PersistentOfficer) error {
	blob, err := r.backend.Get(ctx, r.officerKey(officer.Username))
	if err != nil {
		if errors.Is(err, seal.ErrSecretNotFound) {
			return r.Save(ctx, officer)
		}
		return err
	}
	var persisted PersistentOfficer
	if err := json.Unmarshal(blob, &persisted); err != nil {
		return &OfficerRegistryError{Op: "unmarshal", Err: err}
	}
	if !sameHolderIdentity(&persisted, officer) {
		return &HolderRecordConflictError{Username: officer.Username}
	}
	if officer.Distribution == persisted.Distribution && officer.ClaimedAt.After(persisted.ClaimedAt) {
		persisted.ClaimedAt = officer.ClaimedAt
		return r.Save(ctx, &persisted)
	}
	return nil
}

// sameHolderIdentity reports whether a and b enrol the same person: the same
// issued certificate, signing key and envelope recipient key.
func sameHolderIdentity(a, b *PersistentOfficer) bool {
	return a.CertThumbprint == b.CertThumbprint &&
		a.PubKeyPEM == b.PubKeyPEM &&
		a.EncryptionKEM == b.EncryptionKEM &&
		bytes.Equal(a.EncryptionKey, b.EncryptionKey)
}

// Reload empties the in-memory cache and re-populates it from the backend.
// This is intended to be called after barrier unseal so the in-memory
// view is consistent with what the data plane sees.
//
// Returns ErrSealed when invoked while the underlying barrier is sealed.
func (r *OfficerRegistry) Reload(ctx context.Context) error {
	keys, err := r.backend.List(ctx, r.prefix)
	if err != nil {
		return err
	}

	rebuilt := make(map[string]*PersistentOfficer, len(keys))
	for _, k := range keys {
		blob, getErr := r.backend.Get(ctx, k)
		if getErr != nil {
			return getErr
		}
		var officer PersistentOfficer
		if err := json.Unmarshal(blob, &officer); err != nil {
			return &OfficerRegistryError{Op: "unmarshal", Err: err}
		}
		if officer.Username == "" {
			officer.Username = strings.TrimPrefix(k, r.prefix)
		}
		cp := officer
		rebuilt[officer.Username] = &cp
	}

	r.mu.Lock()
	r.cache = rebuilt
	r.mu.Unlock()
	return nil
}

// Cached returns a snapshot of the in-memory cache without consulting
// the backend. Used by callers that need a synchronous view (for example
// during barrier-sealed Status reporting). The returned slice is a
// defensive copy.
func (r *OfficerRegistry) Cached() []*PersistentOfficer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*PersistentOfficer, 0, len(r.cache))
	for _, v := range r.cache {
		cp := *v
		out = append(out, &cp)
	}
	sortOfficersByEnrolledAt(out)
	return out
}

// officerKey returns the storage key for the given username using this
// registry's configured prefix.
func (r *OfficerRegistry) officerKey(username string) string {
	return r.prefix + username
}

// sortOfficersByEnrolledAt sorts officers in ascending enrolled-at order
// with username as a stable tiebreaker. Avoids importing sort.Slice for
// readability while keeping the comparison strict.
func sortOfficersByEnrolledAt(officers []*PersistentOfficer) {
	// Insertion sort is fine for the expected M-of-N officer counts (<32).
	for i := 1; i < len(officers); i++ {
		j := i
		for j > 0 && officerLess(officers[j], officers[j-1]) {
			officers[j], officers[j-1] = officers[j-1], officers[j]
			j--
		}
	}
}

// officerLess returns true if a should sort before b.
func officerLess(a, b *PersistentOfficer) bool {
	if a.EnrolledAt.Equal(b.EnrolledAt) {
		return a.Username < b.Username
	}
	return a.EnrolledAt.Before(b.EnrolledAt)
}
