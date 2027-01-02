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

// Package tenantobjects stores a tenant's objects through go-objstore.
package tenantobjects

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// healthPrefix is the prefix a health check lists. Every tenant's objects are
// under it, so a credential limited to them can still be checked.
const healthPrefix = "t/"

// Backend configures one named object backend.
type Backend struct {
	// Name is what a call names the backend by, unique in its Set.
	Name string
	// Provider is the go-objstore provider, one CheckProvider accepts.
	Provider string
	// Settings are the provider's plain settings. A credential in them is
	// refused.
	Settings map[string]string
	// Tier is the embedder's label for the backend. No provider reads it yet.
	Tier string
	// Tenant is the one tenant the backend belongs to. Empty means it is the
	// deployment's, open to every tenant.
	Tenant string
	// Credentials names the files that hold the provider's credential. They
	// are read once, when the backend is opened.
	Credentials objstore.CredentialFiles
}

// Set is a fixed set of open backends, safe for concurrent use.
type Set struct {
	backends map[string]openBackend
}

// openBackend is a backend of a Set after its open.
type openBackend struct {
	tenant string
	store  objstore.Store
}

// serves reports whether tenantID may use the backend.
func (b openBackend) serves(tenantID string) bool {
	return b.tenant == "" || b.tenant == tenantID
}

// backendHealth is what Set.Health found for one backend.
type backendHealth struct {
	// Reachable reports whether the backend answered.
	Reachable bool
	// LastError is why it did not, nil when it did. Its text holds nothing the
	// provider wrote, which could quote a request or a credential.
	LastError error
	// Checked is when the check ended.
	Checked time.Time
}

// NewSet checks every backend and then opens each one once. A backend that is
// refused by a check leaves nothing opened and no credential file read; one
// that fails to open closes those opened before it.
func NewSet(backends []Backend) (*Set, error) {
	seen := make(map[string]struct{}, len(backends))
	for i := range backends {
		b := &backends[i]
		if b.Name == "" {
			return nil, errBackendUnnamed
		}
		if _, dup := seen[b.Name]; dup {
			return nil, &duplicateBackendError{Name: b.Name}
		}
		seen[b.Name] = struct{}{}
		if err := objstore.CheckProvider(b.Provider, b.Settings, objstore.WithCredentialFiles(b.Credentials)); err != nil {
			return nil, &backendError{Name: b.Name, Err: err}
		}
	}
	s := &Set{backends: make(map[string]openBackend, len(backends))}
	for i := range backends {
		b := &backends[i]
		// The provider gets its own copy: it may keep the map.
		store, err := objstore.OpenStore(b.Provider, maps.Clone(b.Settings), objstore.WithCredentialFiles(b.Credentials))
		if err != nil {
			return nil, errors.Join(&backendError{Name: b.Name, Err: openCause(err)}, s.closeStores())
		}
		s.backends[b.Name] = openBackend{tenant: b.Tenant, store: store}
	}
	return s, nil
}

// For returns the store of the backend a call for tenantID names. A name the
// set does not have is an *UnknownBackendError, another tenant's backend a
// *BackendOwnerError.
func (s *Set) For(tenantID, name string) (objstore.Store, error) {
	b, ok := s.backends[name]
	if !ok {
		return nil, &UnknownBackendError{Backend: name}
	}
	if !b.serves(tenantID) {
		return nil, &BackendOwnerError{Backend: name, Tenant: tenantID}
	}
	return b.store, nil
}

// eachFor calls fn with the store of every backend tenantID may use: the
// deployment's and its own. An error does not end the walk; the result joins
// them, each under its backend's name and without the provider's text. A nil
// Set has no backends.
func (s *Set) eachFor(tenantID string, fn func(store objstore.Store) error) error {
	if s == nil {
		return nil
	}
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(s.backends)) {
		b := s.backends[name]
		if !b.serves(tenantID) {
			continue
		}
		if err := fn(b.store); err != nil {
			errs = append(errs, &backendError{Name: name, Err: &providerError{cause: err}})
		}
	}
	return errors.Join(errs...)
}

// Health asks every backend, side by side, whether it answers this node, and
// returns the answers by backend name. It writes nothing. ctx bounds the
// checks as far as the providers honour it.
func (s *Set) Health(ctx context.Context) map[string]backendHealth {
	var (
		mu     sync.Mutex
		wg     sync.WaitGroup
		report = make(map[string]backendHealth, len(s.backends))
	)
	for name, b := range s.backends {
		wg.Go(func() {
			h := backendHealth{Reachable: true}
			if err := probe(ctx, b.store); err != nil {
				h = backendHealth{LastError: &backendError{Name: name, Err: &providerError{cause: err}}}
			}
			h.Checked = time.Now().UTC()
			mu.Lock()
			defer mu.Unlock()
			report[name] = h
		})
	}
	wg.Wait()
	return report
}

// probe reports why store does not answer, nil when it does. A listing is the
// question a missing bucket answers with an error; a filesystem store answers
// a missing root with an empty listing, after a walk of the whole tree, so its
// root is looked at instead.
func probe(ctx context.Context, store objstore.Store) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if local, ok := store.(objcommon.PathAccessor); ok {
		return probeRoot(local.LocalPath())
	}
	_, err := store.ListWithOptions(ctx, &objcommon.ListOptions{Prefix: healthPrefix, MaxResults: 1})
	return err
}

// probeRoot reports why the directory root cannot be read.
func probeRoot(root string) error {
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer r.Close()
	dir, err := r.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	if _, err := dir.Readdirnames(1); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// closeStores closes every open store that has a Close.
func (s *Set) closeStores() error {
	var errs []error
	for name, b := range s.backends {
		switch c := b.store.(type) {
		case interface{ Close() error }:
			if err := c.Close(); err != nil {
				errs = append(errs, &backendError{Name: name, Err: &providerError{cause: err}})
			}
		case interface{ Close() }:
			c.Close()
		}
	}
	return errors.Join(errs...)
}
