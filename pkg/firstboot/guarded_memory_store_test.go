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

package firstboot

import (
	"bytes"
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// guardedMemoryKVStore adds kvstore.MultiGuardedBatchKVStore to the real
// in-memory store, so the System promotion -- which writes the sentinel and
// the record in one guarded batch and refuses a store that cannot -- runs
// against the real user store in these tests. A batch and a read of one key
// exclude each other on batchMu, so no read sees half a batch; a plain write
// takes no part in it.
type guardedMemoryKVStore struct {
	*kvstore.MemoryKVStore
	batchMu sync.RWMutex
}

var _ kvstore.MultiGuardedBatchKVStore = (*guardedMemoryKVStore)(nil)

func newGuardedMemoryKVStore() *guardedMemoryKVStore {
	return &guardedMemoryKVStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
}

// Get implements kvstore.KVStore.
func (s *guardedMemoryKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.batchMu.RLock()
	defer s.batchMu.RUnlock()
	return s.MemoryKVStore.Get(ctx, key)
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore through
// PutAllIfAllUnchanged, as the production adapters do.
func (s *guardedMemoryKVStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// PutAllIfAllUnchanged applies writes only while every guard holds: a nil
// Guard.Value requires the key to be absent, any other value requires it to
// be present and equal.
func (s *guardedMemoryKVStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	for _, g := range guards {
		exists, err := s.Exists(ctx, g.Key)
		if err != nil {
			return false, err
		}
		if g.Value == nil {
			if exists {
				return false, nil
			}
			continue
		}
		v, err := s.MemoryKVStore.Get(ctx, g.Key)
		if err != nil {
			return false, err
		}
		if !exists || !bytes.Equal(v, g.Value) {
			return false, nil
		}
	}
	for _, w := range writes {
		if w.Delete {
			if err := s.Delete(ctx, w.Key); err != nil {
				return false, err
			}
			continue
		}
		if err := s.Put(ctx, w.Key, w.Value); err != nil {
			return false, err
		}
	}
	return true, nil
}
