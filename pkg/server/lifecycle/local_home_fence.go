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

package lifecycle

import (
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// fencedStorage is the store of a memory home: every write to it (a Set,
// Delete or DeleteRange, or a batch's Commit) is refused once fence has run.
// A memory home's records are taken for its seal (sealMemory) after the
// fence, so they are one consistent copy, and an operation still running on
// the home when its seal drain times out cannot report a write the seal did
// not take: the write fails with ErrLocalHomeClosing.
type fencedStorage struct {
	storage.Storage

	tenantID string
	mu       sync.RWMutex
	fenced   bool
}

// fence refuses every later write. A write already admitted ends before
// fence returns.
func (s *fencedStorage) fence() {
	s.mu.Lock()
	s.fenced = true
	s.mu.Unlock()
}

// write runs op unless the store is fenced, holding the fence off until op
// ends.
func (s *fencedStorage) write(op func() error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.fenced {
		return &LocalTenantHomeError{TenantID: s.tenantID, Err: ErrLocalHomeClosing}
	}
	return op()
}

// Set implements storage.Storage.
func (s *fencedStorage) Set(key, value []byte) error {
	return s.write(func() error { return s.Storage.Set(key, value) })
}

// Delete implements storage.Storage.
func (s *fencedStorage) Delete(key []byte) error {
	return s.write(func() error { return s.Storage.Delete(key) })
}

// DeleteRange implements storage.Storage.
func (s *fencedStorage) DeleteRange(start, end []byte) error {
	return s.write(func() error { return s.Storage.DeleteRange(start, end) })
}

// Batch implements storage.Storage: the batch's Commit is fenced.
func (s *fencedStorage) Batch() storage.Batch {
	return &fencedBatch{Batch: s.Storage.Batch(), s: s}
}

// fencedBatch is a batch of a fencedStorage.
type fencedBatch struct {
	storage.Batch
	s *fencedStorage
}

// Commit implements storage.Batch.
func (b *fencedBatch) Commit() error {
	return b.s.write(b.Batch.Commit)
}
