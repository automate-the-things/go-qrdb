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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// casOnlyHome is a record store that swaps a record by comparing its bytes
// alone: it reports no multi-key guarded batch, so no write of the record
// advances a revision a paused writer is guarded on.
type casOnlyHome struct {
	*recordSwapHookStore
}

func (casOnlyHome) HasGuardedBatch() bool { return false }

// On a record store with no revision fence, an update by a second catalog
// that leaves the record's bytes as they were does not stop a relocation
// paused before its swap. Its settle must not narrow the paused writer's
// moving claim to the old root: when the paused swap commits, the new root
// is still reserved (review round 8, finding 8).
func TestKVCatalog_CASOnlyStoreKeepsAPausedRelocationsClaim(t *testing.T) {
	ctx := context.Background()
	_, home, homes, cats := newRelocationRace(t, 2)
	homes.homes["iso"] = casOnlyHome{home}
	catA, catB := cats[0], cats[1]
	committed := false
	home.before = func() {
		if err := catB.Update(ctx, "iso", "app", "i1", func(*DatabaseMeta) error { return nil }); err != nil {
			t.Fatalf("B Update: %v", err)
		}
		home.after = func(swapped bool) {
			if !swapped {
				return
			}
			committed = true
			homes.sealed["iso"] = true
			dirs := sealedRootDirs(t, catB)
			homes.sealed["iso"] = false
			if !containsDir(dirs, "/new/app") {
				t.Fatalf("sealed roots when the paused relocation's swap committed = %v, want /new/app reserved", dirs)
			}
		}
	}
	if err := catA.Update(ctx, "iso", "app", "i1", moveTo("/new/app")); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if !committed {
		t.Fatal("setup: the relocation did not commit")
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
