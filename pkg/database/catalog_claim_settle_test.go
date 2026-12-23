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
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// settleTestCatalog is a catalog over a fresh memory store, and a record
// whose root claim it settles.
func settleTestCatalog(t *testing.T) (*KVCatalog, DatabaseMeta) {
	t.Helper()
	cat, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	meta := DatabaseMeta{
		TenantID:    "tenant-a",
		Name:        "app",
		Incarnation: "inc-1",
		Backend:     BackendPebble,
		DataDir:     "/var/lib/qrdb/app",
	}
	return cat, meta
}

// readClaim decodes the root claim at the record's key; it fails the test
// when there is none.
func readClaim(t *testing.T, cat *KVCatalog, meta DatabaseMeta) rootClaimRecord {
	t.Helper()
	key := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	data, err := cat.system.Get(context.Background(), key)
	if err != nil || data == nil {
		t.Fatalf("Get(%s) = %q, %v; want the claim", key, data, err)
	}
	claim, err := decodeRootClaim(key, data)
	if err != nil {
		t.Fatalf("decodeRootClaim: %v", err)
	}
	return claim
}

// A record whose claim is gone has it written back, committed, so the root
// stays claimed.
func TestSettleClaim_WritesAMissingClaimCommitted(t *testing.T) {
	cat, meta := settleTestCatalog(t)
	if err := cat.settleClaim(context.Background(), meta, true); err != nil {
		t.Fatalf("settleClaim = %v, want nil", err)
	}
	if claim := readClaim(t, cat, meta); !claimMatches(claim, meta) {
		t.Fatalf("settled claim %+v does not match the record", claim)
	}
}

// A pending claim of the record's root is rewritten committed.
func TestSettleClaim_CommitsAPendingClaim(t *testing.T) {
	cat, meta := settleTestCatalog(t)
	ctx := context.Background()
	pending, err := rootClaim(meta, claimPending, time.Now())
	if err != nil {
		t.Fatalf("rootClaim: %v", err)
	}
	key := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	if err := cat.system.Put(ctx, key, pending); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := cat.settleClaim(ctx, meta, true); err != nil {
		t.Fatalf("settleClaim = %v, want nil", err)
	}
	if claim := readClaim(t, cat, meta); claim.State != claimCommitted || !claimMatches(claim, meta) {
		t.Fatalf("claim after settle = %+v, want committed and matching", claim)
	}
}

// A claim that cannot be decoded is refused, not overwritten: the settle
// fails with the read error and the stored value is left as it was.
func TestSettleClaim_RefusesAnUndecodableClaim(t *testing.T) {
	cat, meta := settleTestCatalog(t)
	ctx := context.Background()
	key := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	garbage := []byte("{not a claim")
	if err := cat.system.Put(ctx, key, garbage); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := cat.settleClaim(ctx, meta, true)
	var writeErr *CatalogWriteError
	var readErr *CatalogReadError
	if !errors.As(err, &writeErr) || writeErr.Key != key || !errors.As(err, &readErr) {
		t.Fatalf("settleClaim = %v, want *CatalogWriteError{%s} over a *CatalogReadError", err, key)
	}
	if got, gerr := cat.system.Get(ctx, key); gerr != nil || !bytes.Equal(got, garbage) {
		t.Fatalf("the refused claim was changed: %q, %v", got, gerr)
	}
}

// A move of a root whose claim is gone takes the record's old placement as
// the claim it replaces, and claims the new placement with the old one as
// its prior until the move's outcome is known.
func TestMoveClaim_WithoutAClaimTakesTheOldPlacementAsPrevious(t *testing.T) {
	cat, before := settleTestCatalog(t)
	after := before
	after.DataDir = "/srv/qrdb/app"

	key, previous, err := cat.moveClaim(context.Background(), before, after, true)
	if err != nil {
		t.Fatalf("moveClaim = %v, want nil", err)
	}
	if want := rootClaimKey(after.TenantID, after.Incarnation, after.Name); key != want {
		t.Fatalf("moveClaim key = %q, want %q", key, want)
	}
	old, err := decodeRootClaim(key, previous)
	if err != nil {
		t.Fatalf("decode previous: %v", err)
	}
	if !claimMatches(old, before) {
		t.Fatalf("previous claim %+v is not the old placement", old)
	}
	moving := readClaim(t, cat, after)
	if moving.Prior == nil || moving.Prior.DataDir != before.DataDir || moving.DataDir != after.DataDir {
		t.Fatalf("stored claim %+v, want the new placement with the old one as prior", moving)
	}
}

// A move that changes nothing the claim records writes nothing.
func TestMoveClaim_SamePlacementWritesNothing(t *testing.T) {
	cat, before := settleTestCatalog(t)
	key, previous, err := cat.moveClaim(context.Background(), before, before, true)
	if err != nil || key != "" || previous != nil {
		t.Fatalf("moveClaim(same) = %q, %q, %v; want nothing", key, previous, err)
	}
	k := rootClaimKey(before.TenantID, before.Incarnation, before.Name)
	if got, gerr := cat.system.Get(context.Background(), k); gerr != nil || got != nil {
		t.Fatalf("a no-op move wrote a claim: %q, %v", got, gerr)
	}
}
