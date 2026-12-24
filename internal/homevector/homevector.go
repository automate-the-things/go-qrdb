// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

// Package homevector keeps an isolated tenant's vectors in the tenant's
// home: a vector store in the home's directory, its files encrypted under the
// tenant's barrier, and the vector service over it. A standalone home and a
// Raft home group's replica each own one Store. Vectors are local to the
// node in both, as the node's own vector store is.
package homevector

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

const (
	// memTableSize and cacheSize bound the memory of one home's vector
	// store. A node opens one for each tenant that uses vectors, so they are
	// far below the node-wide store's.
	memTableSize = 4 << 20
	cacheSize    = 16 << 20
)

// ErrClosed is returned by Open once the store is stopped: its home is
// closing. The home's next open serves the same vectors.
var ErrClosed = fmt.Errorf("homevector: the home's vector store is closed: %w", homecoord.ErrHomeUnavailable)

// Config configures a Store.
type Config struct {
	// Dir is the directory of the vector store.
	Dir string
	// Memory holds the store's files in place of the disk, for a memory
	// home; nil uses the disk.
	Memory *Memory
	// Barrier is the tenant's barrier.
	Barrier *seal.StorageBarrier
	// Logger logs the store and its service.
	Logger interfaces.Logger
	// Caches makes the store read through caches the homes share, dropping
	// the one the options hold; nil gives the store a small cache of its own.
	Caches func(*pebble.Options)
	// Options are the options of the vector service.
	Options []service.VectorServiceOption
}

// Memory holds the files of a memory home's vector store, encrypted under
// the tenant's barrier, from one open of the home to the next.
type Memory struct {
	mu sync.Mutex
	fs vfs.FS
}

// files returns the held files, dropping them first when reset is set.
func (m *Memory) files(reset bool) vfs.FS {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fs == nil || reset {
		m.fs = vfs.NewMem()
	}
	return m.fs
}

// Store is the vector store of one open home. It is opened on its first use,
// so a tenant without vectors costs nothing.
type Store struct {
	cfg Config

	mu      sync.Mutex
	stopped bool
	storage vectorstorage.Storage
	svc     service.VectorServicer
}

// New returns the vector store cfg describes, not yet open.
func New(cfg Config) *Store { return &Store{cfg: cfg} }

// Open returns the vector service over the store, opening both on the first
// call. It fails with seal.ErrSealed while the tenant is sealed and with
// ErrClosed once Stop or Close has begun.
func (s *Store) Open() (service.VectorServicer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return nil, ErrClosed
	}
	if s.sealed() {
		return nil, seal.ErrSealed
	}
	if s.svc != nil {
		return s.svc, nil
	}
	err := s.openLocked(false)
	if err != nil && s.cfg.Memory != nil && !s.sealed() {
		// Files the tenant's key does not open are those of an earlier
		// incarnation of the tenant, which is gone.
		err = s.openLocked(true)
	}
	if err != nil {
		if s.sealed() {
			return nil, seal.ErrSealed
		}
		return nil, err
	}
	return s.svc, nil
}

// sealed reports whether the tenant's barrier is sealed or sealing.
func (s *Store) sealed() bool {
	b := s.cfg.Barrier
	return b == nil || b.IsSealed() || b.Quiesce().Closed()
}

// openLocked opens the storage and the service over it. The caller holds
// s.mu.
func (s *Store) openLocked(reset bool) error {
	cfg := vectorstorage.DefaultConfig(s.cfg.Dir)
	cfg.MemTableSize = memTableSize
	cfg.CacheSize = cacheSize
	var own *pebble.Cache
	stg, err := vectorstorage.NewPebbleVectorStorage(cfg, s.cfg.Logger,
		func(o *pebble.Options) {
			if s.cfg.Memory != nil {
				o.FS = s.cfg.Memory.files(reset)
			}
			if s.cfg.Caches != nil {
				s.cfg.Caches(o)
				return
			}
			own = o.Cache
		},
		vectorstorage.WithEncryptor(atrest.New(s.cfg.Barrier)))
	if own != nil {
		// The open database holds a reference of its own, so its close frees
		// the plaintext blocks.
		own.Unref()
	}
	if err != nil {
		return err
	}
	svc, err := service.NewVectorService(stg, s.cfg.Logger, s.cfg.Options...)
	if err != nil {
		return errors.Join(err, stg.Close())
	}
	s.storage, s.svc = stg, svc
	return nil
}

// Stop refuses later use of the store, cancels the service's background
// compactions and index rebuilds, and returns once each has ended. A nil
// Store has nothing to stop or close.
func (s *Store) Stop() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.stopped = true
	svc := s.svc
	s.mu.Unlock()
	if closer, ok := svc.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// Close stops the service (Stop), then closes the storage under it. It is
// idempotent.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	err := s.Stop()
	s.mu.Lock()
	stg := s.storage
	s.storage = nil
	s.mu.Unlock()
	if stg == nil {
		return err
	}
	return errors.Join(err, stg.Close())
}
