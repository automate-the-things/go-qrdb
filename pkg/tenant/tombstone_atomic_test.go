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

package tenant

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// bareUndoStore hides every conditional write of the store it wraps, so
// only Get, Put, Delete and List remain.
type bareUndoStore struct{ inner undoStore }

func (p bareUndoStore) Get(ctx context.Context, key string) ([]byte, error) {
	return p.inner.Get(ctx, key)
}

func (p bareUndoStore) Put(ctx context.Context, key string, value []byte) error {
	return p.inner.Put(ctx, key, value)
}

func (p bareUndoStore) Delete(ctx context.Context, key string) error {
	return p.inner.Delete(ctx, key)
}

func (p bareUndoStore) List(ctx context.Context, prefix string) ([]string, error) {
	return p.inner.List(ctx, prefix)
}

// TestPutDeletionTombstone_RefusesStoreWithoutCAS proves a deletion
// tombstone is never written by a plain put: a store with neither
// put-if-absent nor compare-and-swap is refused with
// ErrTombstoneStoreNotAtomic and nothing is written (go-qrdb#1783).
func TestPutDeletionTombstone_RefusesStoreWithoutCAS(t *testing.T) {
	backends := map[string]func() undoStore{
		"standalone": func() undoStore { return kvstore.NewMemoryKVStore() },
		"raft":       func() undoStore { return seal.NewMemoryBackend() },
	}
	for name, mk := range backends {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			inner := mk()
			ts := &Tombstone{
				ID:        "t-plain",
				DeletedAt: time.Now().UTC(),
				Deletion:  &DeletionRecord{ID: "d-plain", Actor: "admin"},
			}
			err := putTombstone(ctx, bareUndoStore{inner: inner}, ts.ID, ts)
			if !errors.Is(err, ErrTombstoneStoreNotAtomic) {
				t.Fatalf("putTombstone on a store without CAS = %v, want ErrTombstoneStoreNotAtomic", err)
			}
			if got, gerr := inner.Get(ctx, tombstoneKey(ts.ID)); gerr == nil && got != nil {
				t.Fatalf("tombstone written despite the refusal: %s", got)
			}
		})
	}
}
