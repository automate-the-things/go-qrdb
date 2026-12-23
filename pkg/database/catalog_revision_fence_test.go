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

package database

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// revisionWrittenBetweenReads is a store on which another catalog writes
// the revision at key between a reader's Get, which finds it absent, and
// its Exists.
type revisionWrittenBetweenReads struct {
	*kvstore.MemoryKVStore
	key   string
	value []byte
}

func (s revisionWrittenBetweenReads) Exists(ctx context.Context, key string) (bool, error) {
	if key == s.key {
		if err := s.MemoryKVStore.Put(ctx, key, s.value); err != nil {
			return false, err
		}
	}
	return s.MemoryKVStore.Exists(ctx, key)
}

// A revision another catalog initializes between the reader's Get and its
// Exists is read and advanced, not refused as stored empty (round 9,
// finding 8).
func TestReadRevision_ConcurrentInitialWriteIsRead(t *testing.T) {
	ctx := context.Background()
	key := catalogRevisionKey("acme", "orders")
	written := []byte{0, 0, 0, 0, 0, 0, 0, 1}
	store := revisionWrittenBetweenReads{MemoryKVStore: kvstore.NewMemoryKVStore(), key: key, value: written}
	current, next, err := readRevision(ctx, store, key)
	if err != nil {
		t.Fatalf("readRevision = %v, want the revision the other catalog wrote", err)
	}
	if string(current) != string(written) || string(next) != string([]byte{0, 0, 0, 0, 0, 0, 0, 2}) {
		t.Fatalf("readRevision = %v, %v; want %v and its successor", current, next, written)
	}
}

// casOnlyHome is a record store that swaps a record by comparing its bytes
// alone: it reports no multi-key guarded batch, so no write of the record
// advances a revision a paused writer is guarded on.
type casOnlyHome struct {
	*recordSwapHookStore
}

func (casOnlyHome) HasGuardedBatch() bool { return false }

// On a record store with no revision fence, a writer that swaps the record
// by its bytes alone cannot see another writer's write that left them as
// they were, so no settle could tell its moving claim from a stale one. A
// relocation there is refused before it changes any claim, and nothing
// is swapped (review round 8 finding 8, round 9 finding 6).
func TestKVCatalog_CASOnlyStoreRefusesARelocation(t *testing.T) {
	ctx := context.Background()
	_, home, homes, cats := newRelocationRace(t, 2)
	homes.homes["iso"] = casOnlyHome{home}
	catA, catB := cats[0], cats[1]
	swapped := false
	home.before = func() { swapped = true }
	err := catA.Update(ctx, "iso", "app", "i1", moveTo("/new/app"))
	if !errors.Is(err, errUnfencedClaimMove) {
		t.Fatalf("relocation on a CAS-only store = %v, want errUnfencedClaimMove", err)
	}
	if swapped {
		t.Fatal("the refused relocation reached its record swap")
	}
	homes.sealed["iso"] = true
	dirs := sealedRootDirs(t, catB)
	homes.sealed["iso"] = false
	if containsDir(dirs, "/new/app") {
		t.Fatalf("sealed roots after the refused relocation = %v, want /new/app not claimed", dirs)
	}
	// An update that moves no root still commits there.
	if err := catB.Update(ctx, "iso", "app", "i1", func(*DatabaseMeta) error { return nil }); err != nil {
		t.Fatalf("B Update: %v", err)
	}
}

// settleClaim narrows a moving claim only when the caller reports the record
// fenced; unfenced, the claim keeps both roots.
func TestSettleClaim_UnfencedKeepsAMovingClaim(t *testing.T) {
	cat, meta := settleTestCatalog(t)
	ctx := context.Background()
	next := meta
	next.DataDir = "/var/lib/qrdb/moved"
	moving, err := movingRootClaim(meta, next, time.Now())
	if err != nil {
		t.Fatalf("movingRootClaim: %v", err)
	}
	key := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	if err := cat.system.Put(ctx, key, moving); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := cat.settleClaim(ctx, meta, false); err != nil {
		t.Fatalf("settleClaim unfenced = %v, want nil", err)
	}
	if claim := readClaim(t, cat, meta); claim.Prior == nil {
		t.Fatalf("unfenced settle narrowed the moving claim to %+v", claim)
	}
	if err := cat.settleClaim(ctx, meta, true); err != nil {
		t.Fatalf("settleClaim fenced = %v, want nil", err)
	}
	if claim := readClaim(t, cat, meta); claim.Prior != nil || !claimMatches(claim, meta) {
		t.Fatalf("fenced settle left %+v, want the record's root alone", claim)
	}
}

// A revision stored empty, on a store whose Get reads it as absent, fails an
// update and a create of the name at once with a typed read error, rather
// than a guarded write that every retry is refused by (finding 9).
func TestKVCatalog_EmptyRevisionReadAsAbsentIsRefused(t *testing.T) {
	for name, op := range map[string]func(context.Context, *KVCatalog) error{
		"update": func(ctx context.Context, cat *KVCatalog) error {
			return cat.Update(ctx, "acme", "orders", "i1", func(rec *DatabaseMeta) error {
				rec.Dropping = true
				return nil
			})
		},
		"create": func(ctx context.Context, cat *KVCatalog) error {
			if err := cat.Delete(ctx, "acme", "orders", "i1", ""); err != nil {
				return err
			}
			return cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i2"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			// The deadline only bounds a regression: a refusal returns at
			// once, a retry loop would spin until it.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			store := emptyAsAbsentStore{kvstoretest.NewGuardedMemoryStore()}
			cat, err := NewKVCatalog(store, nil)
			if err != nil {
				t.Fatalf("NewKVCatalog: %v", err)
			}
			if err := cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := store.Put(ctx, catalogRevisionKey("acme", "orders"), []byte{}); err != nil {
				t.Fatalf("Put: %v", err)
			}
			err = op(ctx, cat)
			var readErr *CatalogReadError
			if !errors.As(err, &readErr) || readErr.Key != catalogRevisionKey("acme", "orders") {
				t.Fatalf("%s = %v, want *CatalogReadError on the revision", name, err)
			}
			if ctx.Err() != nil {
				t.Fatalf("%s retried until the deadline: %v", name, ctx.Err())
			}
		})
	}
}
