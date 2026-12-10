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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// Helpers — reuse afMockKV from authfactor_service_test.go
// ---------------------------------------------------------------------------

type stubUserStateUpdater struct {
	calls map[uint64]bool
}

func newStubUserStateUpdater() *stubUserStateUpdater {
	return &stubUserStateUpdater{calls: make(map[uint64]bool)}
}

func (s *stubUserStateUpdater) SetUserActive(_ context.Context, id uint64, active bool) error {
	s.calls[id] = active
	return nil
}

func newTestUserAuthFactorService(t *testing.T, users UserStateUpdater) (UserAuthFactorServicer, *afMockKV) {
	t.Helper()
	kv := newAFMockKV()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: users,
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return svc, kv
}

func mtlsFactor(id string, userID uint64, key []byte) *auth.AuthFactor {
	return &auth.AuthFactor{
		ID:         id,
		UserID:     userID,
		Type:       auth.AuthFactorMTLS,
		Credential: key,
		Label:      "mtls-" + id,
	}
}

func fido2Factor(id string, userID uint64, key []byte) *auth.AuthFactor {
	return &auth.AuthFactor{
		ID:         id,
		UserID:     userID,
		Type:       auth.AuthFactorFIDO2,
		Credential: key,
		Label:      "fido2-" + id,
	}
}

func pivFactor(id string, userID uint64, key []byte) *auth.AuthFactor {
	return &auth.AuthFactor{
		ID:         id,
		UserID:     userID,
		Type:       auth.AuthFactorPIV,
		Credential: key,
		Label:      "piv-" + id,
	}
}

// ---------------------------------------------------------------------------
// NewUserAuthFactorService
// ---------------------------------------------------------------------------

func TestNewUserAuthFactorService_nilKV(t *testing.T) {
	_, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: nil})
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("expected ErrInvalidFactor, got %v", err)
	}
}

func TestNewUserAuthFactorService_ok(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	if svc == nil {
		t.Fatal("nil svc")
	}
}

// ---------------------------------------------------------------------------
// Add / List / Get round trips
// ---------------------------------------------------------------------------

func TestAdd_List_Get_eachType(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	cases := []*auth.AuthFactor{
		mtlsFactor("m1", 1, []byte("mtls-fp-1")),
		fido2Factor("f1", 1, []byte("fido2-credID-1")),
		pivFactor("p1", 1, []byte("piv-fp-1")),
	}

	for _, f := range cases {
		if err := svc.Add(ctx, f.UserID, f); err != nil {
			t.Fatalf("Add(%s): %v", f.Type, err)
		}
	}

	list, err := svc.List(ctx, 1)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 3 {
		t.Fatalf("len(List) = %d, want 3", len(list))
	}

	for _, want := range cases {
		got, err := svc.Get(ctx, want.ID)
		if err != nil {
			t.Fatalf("Get(%s): %v", want.ID, err)
		}
		if got.UserID != want.UserID || got.Type != want.Type {
			t.Fatalf("Get mismatch: got %+v want %+v", got, want)
		}
	}
}

func TestAdd_invalidUserID(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	err := svc.Add(context.Background(), 0, mtlsFactor("x", 0, []byte("k")))
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("want ErrInvalidFactor, got %v", err)
	}
}

func TestAdd_unsupportedType(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	bad := &auth.AuthFactor{
		Type:       auth.AuthFactorType("bogus"),
		Credential: []byte("k"),
	}
	err := svc.Add(context.Background(), 1, bad)
	if !errors.Is(err, auth.ErrFactorTypeUnsupported) {
		t.Fatalf("want ErrFactorTypeUnsupported, got %v", err)
	}
}

func TestAdd_emptyCredential(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	err := svc.Add(context.Background(), 1, &auth.AuthFactor{
		Type: auth.AuthFactorMTLS,
	})
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("want ErrInvalidFactor, got %v", err)
	}
}

func TestAdd_duplicateCredential(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k"))); err != nil {
		t.Fatalf("first Add: %v", err)
	}
	err := svc.Add(ctx, 2, mtlsFactor("b", 2, []byte("k")))
	if !errors.Is(err, auth.ErrFactorAlreadyExists) {
		t.Fatalf("want ErrFactorAlreadyExists, got %v", err)
	}
}

// guardedFactorStores names the store shapes a conditional add commits
// through: one with single-key guards, and one with the multi-guarded batch
// as well.
func guardedFactorStores() map[string]func() AuthFactorKV {
	return map[string]func() AuthFactorKV{
		"single-key guards": func() AuthFactorKV { return newAFMockKV() },
		"batch":             func() AuthFactorKV { return kvstoretest.NewGuardedMemoryStore() },
	}
}

// factorStores adds to guardedFactorStores the two shapes an unconditional
// add also runs on: the batch without single-key guards, and a store with no
// guarded write at all.
func factorStores() map[string]func() AuthFactorKV {
	stores := guardedFactorStores()
	stores["batch only"] = func() AuthFactorKV {
		store := kvstoretest.NewGuardedMemoryStore()
		return batchOnlyFactorKV{AuthFactorKV: store, batch: store}
	}
	stores["unguarded"] = func() AuthFactorKV { return unguardedFactorKV{newAFMockKV()} }
	return stores
}

// unguardedFactorKV hides every guarded write of the store it wraps.
type unguardedFactorKV struct{ AuthFactorKV }

// batchOnlyFactorKV offers the multi-guarded batch and no single-key guard.
type batchOnlyFactorKV struct {
	AuthFactorKV
	batch factorBatchStore
}

var _ factorBatchStore = batchOnlyFactorKV{}

func (b batchOnlyFactorKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return b.batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

// assertFactorIntact fails unless factor id is still the active factor of
// userID holding credential, and still the one its credential logs in as.
func assertFactorIntact(t *testing.T, svc UserAuthFactorServicer, id string, userID uint64, credential string) {
	t.Helper()
	ctx := context.Background()
	got, err := svc.Get(ctx, id)
	if err != nil {
		t.Fatalf("Get %s: %v, want the original factor", id, err)
	}
	if got.UserID != userID || string(got.Credential) != credential || got.RevokedAt != nil {
		t.Fatalf("factor %s = user %d credential %q revoked %v, want user %d credential %q active",
			id, got.UserID, got.Credential, got.RevokedAt, userID, credential)
	}
	login, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte(credential))
	if err != nil || login.ID != id {
		t.Fatalf("login with %q = %+v, %v, want factor %s", credential, login, err, id)
	}
}

// TestAdd_existingIDIsRefusedAndTheOriginalSurvives covers an in-process
// caller naming a factor ID already in use: the add is refused with
// FactorAlreadyExistsError before it writes, so it neither overwrites the
// original nor, once refused, deletes it.
func TestAdd_existingIDIsRefusedAndTheOriginalSurvives(t *testing.T) {
	for storeName, newStore := range factorStores() {
		for userName, user := range map[string]uint64{"same user": 1, "other user": 2} {
			t.Run(storeName+"/"+userName, func(t *testing.T) {
				ctx := context.Background()
				svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: newStore()})
				if err != nil {
					t.Fatalf("NewUserAuthFactorService: %v", err)
				}
				if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k1"))); err != nil {
					t.Fatalf("first Add: %v", err)
				}

				err = svc.Add(ctx, user, mtlsFactor("a", user, []byte("k2")))
				var exists *auth.FactorAlreadyExistsError
				if !errors.As(err, &exists) || exists.FactorID != "a" {
					t.Fatalf("Add for user %d reusing ID a = %v, want FactorAlreadyExistsError{a}", user, err)
				}
				assertFactorIntact(t, svc, "a", 1, "k1")
				if _, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k2")); !errors.Is(err, auth.ErrFactorNotFound) {
					t.Fatalf("login with the refused credential = %v, want ErrFactorNotFound", err)
				}
			})
		}
	}
}

// TestAdd_conditionalReusingAnIDIsRefused is the same refusal through
// AddConditional: a stale condition used to fail after the add had
// overwritten the primary record, and its release then deleted the original.
func TestAdd_conditionalReusingAnIDIsRefused(t *testing.T) {
	for storeName, newStore := range guardedFactorStores() {
		t.Run(storeName, func(t *testing.T) {
			ctx := context.Background()
			svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: newStore()})
			if err != nil {
				t.Fatalf("NewUserAuthFactorService: %v", err)
			}
			if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k1"))); err != nil {
				t.Fatalf("first Add: %v", err)
			}
			version, err := svc.FactorSetVersion(ctx, 1)
			if err != nil {
				t.Fatalf("FactorSetVersion: %v", err)
			}

			stale := version + 1
			_, err = svc.AddConditional(ctx, 1, mtlsFactor("a", 1, []byte("k2")), auth.FactorAddCondition{ExpectedVersion: &stale})
			if !errors.Is(err, auth.ErrFactorAlreadyExists) {
				t.Fatalf("AddConditional reusing ID a = %v, want ErrFactorAlreadyExists", err)
			}
			assertFactorIntact(t, svc, "a", 1, "k1")
		})
	}
}

// TestRotate_toAnIDInUseIsRefusedWithoutTheBatch covers the rotation a store
// with only single-key guards writes one record at a time: a new factor that
// names an ID in use -- another factor's, or the old factor's own -- is
// refused before anything is written.
func TestRotate_toAnIDInUseIsRefusedWithoutTheBatch(t *testing.T) {
	for _, newID := range []string{"b", "a"} {
		t.Run(newID, func(t *testing.T) {
			svc, _ := newTestUserAuthFactorService(t, nil)
			ctx := context.Background()
			for _, f := range []*auth.AuthFactor{mtlsFactor("a", 1, []byte("k1")), mtlsFactor("b", 1, []byte("k2"))} {
				if err := svc.Add(ctx, 1, f); err != nil {
					t.Fatalf("Add %s: %v", f.ID, err)
				}
			}

			err := svc.Rotate(ctx, "a", mtlsFactor(newID, 1, []byte("k3")))
			var exists *auth.FactorAlreadyExistsError
			if !errors.As(err, &exists) || exists.FactorID != newID {
				t.Fatalf("Rotate to ID %s = %v, want FactorAlreadyExistsError{%s}", newID, err, newID)
			}
			assertFactorIntact(t, svc, "a", 1, "k1")
			assertFactorIntact(t, svc, "b", 1, "k2")
		})
	}
}

func TestGet_notFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	_, err := svc.Get(context.Background(), "missing")
	if !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("want ErrFactorNotFound, got %v", err)
	}
}

func TestGet_emptyID(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	_, err := svc.Get(context.Background(), "")
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("want ErrInvalidFactor, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// LookupByCredentialKey
// ---------------------------------------------------------------------------

func TestLookupByCredentialKey_active(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("m1", 1, []byte("fp"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	got, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("fp"))
	if err != nil {
		t.Fatalf("LookupByCredentialKey: %v", err)
	}
	if got.ID != "m1" {
		t.Fatalf("got ID %q, want m1", got.ID)
	}
}

func TestLookupByCredentialKey_revoked(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("primary", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add primary: %v", err)
	}
	if err := svc.Add(ctx, 1, mtlsFactor("backup", 1, []byte("k2"))); err != nil {
		t.Fatalf("Add backup: %v", err)
	}
	if err := svc.Remove(ctx, "backup", false); err != nil {
		t.Fatalf("Remove backup: %v", err)
	}
	_, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k2"))
	if !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("want ErrFactorRevoked, got %v", err)
	}
}

func TestLookupByCredentialKey_notFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	_, err := svc.LookupByCredentialKey(context.Background(), auth.AuthFactorMTLS, []byte("missing"))
	if !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("want ErrFactorNotFound, got %v", err)
	}
}

func TestLookupByCredentialKey_unsupportedType(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	_, err := svc.LookupByCredentialKey(context.Background(), "totp", []byte("k"))
	if !errors.Is(err, auth.ErrFactorTypeUnsupported) {
		t.Fatalf("want ErrFactorTypeUnsupported, got %v", err)
	}
}

func TestLookupByCredentialKey_emptyKey(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	_, err := svc.LookupByCredentialKey(context.Background(), auth.AuthFactorMTLS, nil)
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("want ErrInvalidFactor, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Remove
// ---------------------------------------------------------------------------

func TestRemove_lastFactorBlocks(t *testing.T) {
	users := newStubUserStateUpdater()
	svc, _ := newTestUserAuthFactorService(t, users)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("only", 1, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	err := svc.Remove(ctx, "only", false)
	if !errors.Is(err, auth.ErrLastFactor) {
		t.Fatalf("want ErrLastFactor, got %v", err)
	}
	if active, called := users.calls[1]; called {
		t.Fatalf("refused removal changed the user's state (active=%v); the user must stay active", active)
	}
	f, err := svc.Get(ctx, "only")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !f.IsActive() {
		t.Fatal("refused removal revoked the last factor")
	}
}

func TestRemove_lastFactorForce(t *testing.T) {
	users := newStubUserStateUpdater()
	svc, _ := newTestUserAuthFactorService(t, users)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("only", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Remove(ctx, "only", true); err != nil {
		t.Fatalf("Remove force: %v", err)
	}
	if active, ok := users.calls[7]; !ok || active {
		t.Fatalf("expected SetUserActive(7, false), got calls=%+v", users.calls)
	}
	got, err := svc.Get(ctx, "only")
	if err != nil {
		t.Fatalf("Get after remove: %v", err)
	}
	if got.IsActive() {
		t.Fatal("factor should be revoked after force remove")
	}
}

func TestRemove_nonLastSucceeds(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Add(ctx, 1, fido2Factor("b", 1, []byte("k2"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Remove(ctx, "a", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}
}

func TestRemove_alreadyRevoked(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add a: %v", err)
	}
	if err := svc.Add(ctx, 1, fido2Factor("b", 1, []byte("k2"))); err != nil {
		t.Fatalf("Add b: %v", err)
	}
	if err := svc.Remove(ctx, "a", false); err != nil {
		t.Fatalf("Remove a: %v", err)
	}
	err := svc.Remove(ctx, "a", false)
	if !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("want ErrFactorRevoked, got %v", err)
	}
}

func TestRemove_notFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	err := svc.Remove(context.Background(), "missing", false)
	if !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("want ErrFactorNotFound, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Rotate
// ---------------------------------------------------------------------------

func TestRotate_atomic(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 9, mtlsFactor("old", 9, []byte("oldkey"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	newF := mtlsFactor("new", 9, []byte("newkey"))
	if err := svc.Rotate(ctx, "old", newF); err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	old, err := svc.Get(ctx, "old")
	if err != nil {
		t.Fatalf("Get old: %v", err)
	}
	if old.IsActive() {
		t.Fatal("old factor should be revoked")
	}

	got, err := svc.Get(ctx, "new")
	if err != nil {
		t.Fatalf("Get new: %v", err)
	}
	if !got.IsActive() {
		t.Fatal("new factor should be active")
	}

	// New factor must be discoverable via lookup.
	resolved, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("newkey"))
	if err != nil {
		t.Fatalf("LookupByCredentialKey: %v", err)
	}
	if resolved.ID != "new" {
		t.Fatalf("lookup ID = %q, want new", resolved.ID)
	}
}

func TestRotate_oldNotFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	err := svc.Rotate(context.Background(), "missing", mtlsFactor("new", 1, []byte("k")))
	if !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("want ErrFactorNotFound, got %v", err)
	}
}

func TestRotate_collisionWithThirdParty(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("user1", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add user1: %v", err)
	}
	if err := svc.Add(ctx, 2, mtlsFactor("user2", 2, []byte("k2"))); err != nil {
		t.Fatalf("Add user2: %v", err)
	}
	// Rotate user1's factor onto user2's existing key — collision.
	err := svc.Rotate(ctx, "user1", mtlsFactor("user1-new", 1, []byte("k2")))
	if !errors.Is(err, auth.ErrFactorAlreadyExists) {
		t.Fatalf("want ErrFactorAlreadyExists, got %v", err)
	}
}

func TestRotate_crossUserRejected(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	bad := mtlsFactor("b", 2, []byte("k2"))
	err := svc.Rotate(ctx, "a", bad)
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("want ErrInvalidFactor, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Relabel / MarkUsed
// ---------------------------------------------------------------------------

func TestRelabel(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Relabel(ctx, "a", "renamed"); err != nil {
		t.Fatalf("Relabel: %v", err)
	}
	got, err := svc.Get(ctx, "a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Label != "renamed" {
		t.Fatalf("Label = %q, want renamed", got.Label)
	}
}

func TestRelabel_notFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	err := svc.Relabel(context.Background(), "missing", "x")
	if !errors.Is(err, auth.ErrFactorNotFound) {
		t.Fatalf("want ErrFactorNotFound, got %v", err)
	}
}

// TestRelabel_revoked verifies Relabel rejects revoked factors with
// FactorRevokedError, matching the guard already enforced by Remove and
// Rotate. Renaming a revoked factor is meaningless and would obscure
// audit trails.
func TestRelabel_revoked(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("primary", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add primary: %v", err)
	}
	if err := svc.Add(ctx, 1, mtlsFactor("backup", 1, []byte("k2"))); err != nil {
		t.Fatalf("Add backup: %v", err)
	}
	// Force=false revokes a non-last factor cleanly.
	if err := svc.Remove(ctx, "backup", false); err != nil {
		t.Fatalf("Remove backup: %v", err)
	}
	err := svc.Relabel(ctx, "backup", "renamed")
	if !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("want ErrFactorRevoked, got %v", err)
	}
	// Active factor must still be relabelable.
	if err := svc.Relabel(ctx, "primary", "primary-renamed"); err != nil {
		t.Fatalf("Relabel active: %v", err)
	}
}

func TestMarkUsed_updates(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 1, mtlsFactor("a", 1, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	ts := time.Now().UTC().Truncate(time.Second)
	if err := svc.MarkUsed(ctx, "a", ts); err != nil {
		t.Fatalf("MarkUsed: %v", err)
	}
	got, err := svc.Get(ctx, "a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.LastUsedAt == nil || !got.LastUsedAt.Equal(ts) {
		t.Fatalf("LastUsedAt = %v, want %v", got.LastUsedAt, ts)
	}
}

func TestMarkUsed_emptyID(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	err := svc.MarkUsed(context.Background(), "", time.Now())
	if !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("want ErrInvalidFactor, got %v", err)
	}
}

// gatingFactorKV wraps afMockKV with a mutex (the regression test below
// drives the service from multiple goroutines) and a write gate that parks
// MarkUsed's read-modify-write Put of the primary record — identified as a
// primary-key Put carrying LastUsedAt but no RevokedAt — until the test
// releases it. This deterministically reproduces the interleaving where the
// async MarkUsed goroutine spawned by auth.LoginResolver.Resolve reads the
// factor BEFORE a concurrent Remove revokes it and writes the stale
// (still-active) record back AFTER, silently resurrecting the revoked
// credential (lost update).
type gatingFactorKV struct {
	*afMockKV
	mu sync.Mutex

	// gateArmed is set (before any concurrent access) once the fixture
	// records are in place, so setup writes pass through ungated.
	gateArmed bool

	// staleWriteBlocked is closed when the stale MarkUsed Put parks.
	staleWriteBlocked chan struct{}

	// releaseStaleWrite is closed by the test to unpark the stale Put.
	releaseStaleWrite chan struct{}

	// sawRevokingPut is closed after a RevokedAt-bearing Put is applied.
	sawRevokingPut chan struct{}

	blockOnce sync.Once
	sawOnce   sync.Once
}

// newGatingFactorKV constructs the gate in the disarmed state.
func newGatingFactorKV() *gatingFactorKV {
	return &gatingFactorKV{
		afMockKV:          newAFMockKV(),
		staleWriteBlocked: make(chan struct{}),
		releaseStaleWrite: make(chan struct{}),
		sawRevokingPut:    make(chan struct{}),
	}
}

// Put applies the gate on armed primary-record writes, then delegates to
// the embedded store under the mutex.
func (g *gatingFactorKV) Put(ctx context.Context, key string, val []byte) error {
	revoking := false
	if g.gateArmed && strings.HasPrefix(key, userFactorPrimaryPrefix) {
		var f auth.AuthFactor
		if err := json.Unmarshal(val, &f); err == nil {
			switch {
			case f.RevokedAt != nil:
				revoking = true
			case f.LastUsedAt != nil:
				// MarkUsed's read-modify-write landing with a stale
				// still-active record: park until the test releases it.
				g.blockOnce.Do(func() { close(g.staleWriteBlocked) })
				<-g.releaseStaleWrite
			}
		}
	}
	g.mu.Lock()
	err := g.afMockKV.Put(ctx, key, val)
	g.mu.Unlock()
	if revoking && err == nil {
		g.sawOnce.Do(func() { close(g.sawRevokingPut) })
	}
	return err
}

// Get delegates under the mutex.
func (g *gatingFactorKV) Get(ctx context.Context, key string) ([]byte, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.afMockKV.Get(ctx, key)
}

// Delete delegates under the mutex.
func (g *gatingFactorKV) Delete(ctx context.Context, key string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.afMockKV.Delete(ctx, key)
}

// List delegates under the mutex.
func (g *gatingFactorKV) List(ctx context.Context, prefix string) ([]string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.afMockKV.List(ctx, prefix)
}

// Scan delegates under the mutex.
func (g *gatingFactorKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.afMockKV.Scan(ctx, prefix)
}

// TestMarkUsed_ConcurrentRemove_CannotResurrectRevokedFactor pins the
// fail-closed revocation contract at the MarkUsed/Remove seam: the async
// best-effort LastUsedAt update spawned by every successful login
// resolution (auth.LoginResolver.Resolve) must NEVER write a stale
// still-active record over a concurrent revocation. Without MarkUsed
// holding the service mutex, the interleaving
//
//	MarkUsed.Get(active) -> Remove persists RevokedAt -> MarkUsed.Put(stale)
//
// resurrects the revoked factor and a revoked credential resolves again —
// the regression originally caught by the quicbaas M13 last-factor
// integration test.
func TestMarkUsed_ConcurrentRemove_CannotResurrectRevokedFactor(t *testing.T) {
	kv := newGatingFactorKV()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	ctx := context.Background()

	credential := []byte("piv-last-factor-credential")
	if err := svc.Add(ctx, 1, pivFactor("last", 1, credential)); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Arm the gate AFTER setup so only the contested writes are gated.
	kv.gateArmed = true

	// The login-side async update reads the ACTIVE record, then parks its
	// stale write inside the KV.
	markUsedDone := make(chan error, 1)
	go func() { markUsedDone <- svc.MarkUsed(ctx, "last", time.Now().UTC()) }()
	<-kv.staleWriteBlocked

	// Concurrent force-revocation of the same factor.
	removeDone := make(chan error, 1)
	go func() { removeDone <- svc.Remove(ctx, "last", true) }()

	// Unlocked (buggy) MarkUsed lets Remove's revoking Put land while the
	// stale write is parked — wait for it, then release the stale write so
	// it clobbers the revocation. Correctly serialized MarkUsed makes that
	// ordering impossible (Remove blocks on the service mutex), so the
	// bounded wait lapses and the release simply unparks MarkUsed first.
	select {
	case <-kv.sawRevokingPut:
	case <-time.After(500 * time.Millisecond):
	}
	close(kv.releaseStaleWrite)

	if err := <-markUsedDone; err != nil {
		t.Fatalf("MarkUsed: %v", err)
	}
	if err := <-removeDone; err != nil {
		t.Fatalf("Remove(force=true): %v", err)
	}

	got, err := svc.Get(ctx, "last")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.RevokedAt == nil {
		t.Fatal("revoked factor resurrected: MarkUsed's stale write clobbered RevokedAt (lost update)")
	}
	if _, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorPIV, credential); !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("LookupByCredentialKey after Remove: want ErrFactorRevoked, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Cross-type collision avoidance — same lookup key bytes under different
// factor types must not collide. Same bytes across users is rejected as
// a duplicate (correct: the (type, key) tuple identifies a unique
// credential).
// ---------------------------------------------------------------------------

func TestAdd_sameBytesDifferentType_noCollision(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	key := []byte("ambiguous-32-byte-blob-XXXXXXXXX")

	if err := svc.Add(ctx, 1, mtlsFactor("m1", 1, key)); err != nil {
		t.Fatalf("Add mtls: %v", err)
	}
	if err := svc.Add(ctx, 2, fido2Factor("f2", 2, key)); err != nil {
		t.Fatalf("Add fido2: %v", err)
	}
	if err := svc.Add(ctx, 3, pivFactor("p3", 3, key)); err != nil {
		t.Fatalf("Add piv: %v", err)
	}

	// Each must resolve back to its own user.
	mtls, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, key)
	if err != nil {
		t.Fatalf("Lookup mtls: %v", err)
	}
	if mtls.UserID != 1 {
		t.Fatalf("mtls UserID = %d, want 1", mtls.UserID)
	}
	fido2, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorFIDO2, key)
	if err != nil {
		t.Fatalf("Lookup fido2: %v", err)
	}
	if fido2.UserID != 2 {
		t.Fatalf("fido2 UserID = %d, want 2", fido2.UserID)
	}
	piv, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorPIV, key)
	if err != nil {
		t.Fatalf("Lookup piv: %v", err)
	}
	if piv.UserID != 3 {
		t.Fatalf("piv UserID = %d, want 3", piv.UserID)
	}
}

// ---------------------------------------------------------------------------
// FactorStore interface conformance — verify that the service can be passed
// directly to a LoginResolver and resolve a factor end to end.
// ---------------------------------------------------------------------------

func TestService_implementsFactorStore_andResolves(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	store, ok := svc.(auth.FactorStore)
	if !ok {
		t.Fatal("service does not implement auth.FactorStore")
	}
	users := auth.UserLookupFunc(func(_ context.Context, id uint64) (*auth.Principal, error) {
		return &auth.Principal{ID: id, Username: "u", Active: true}, nil
	})
	r := auth.NewLoginResolver(store, users)

	ctx := context.Background()
	if err := svc.Add(ctx, 99, mtlsFactor("e2e", 99, []byte("e2ekey"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	p, f, err := r.Resolve(ctx, auth.AuthFactorMTLS, []byte("e2ekey"))
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if p.ID != 99 || f.ID != "e2e" {
		t.Fatalf("got p=%+v f=%+v", p, f)
	}
}

// ---------------------------------------------------------------------------
// HasActiveFactor (fail-closed ActiveFactorChecker)
// ---------------------------------------------------------------------------

// failingGetKV wraps afMockKV and injects a Get error for chosen keys, so
// the strict checker's fail-closed behavior under partial reads is testable.
type failingGetKV struct {
	*afMockKV
	failKeys map[string]error
}

func (f *failingGetKV) Get(ctx context.Context, key string) ([]byte, error) {
	if err, ok := f.failKeys[key]; ok {
		return nil, err
	}
	return f.afMockKV.Get(ctx, key)
}

func checkerFor(t *testing.T, svc UserAuthFactorServicer) ActiveFactorChecker {
	t.Helper()
	c, ok := svc.(ActiveFactorChecker)
	if !ok {
		t.Fatal("production service does not implement ActiveFactorChecker")
	}
	return c
}

func TestHasActiveFactor_ActiveAndRevoked(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	c := checkerFor(t, svc)

	// No factors at all.
	has, err := c.HasActiveFactor(ctx, 7)
	if err != nil || has {
		t.Fatalf("empty: has=%v err=%v, want false,nil", has, err)
	}

	// One active factor.
	if err := svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	has, err = c.HasActiveFactor(ctx, 7)
	if err != nil || !has {
		t.Fatalf("active: has=%v err=%v, want true,nil", has, err)
	}

	// Revoke it (force: last active factor) — revoked factors do not count.
	if err := svc.Remove(ctx, "f1", true); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	has, err = c.HasActiveFactor(ctx, 7)
	if err != nil || has {
		t.Fatalf("revoked-only: has=%v err=%v, want false,nil", has, err)
	}
}

func TestHasActiveFactor_ZeroUserIDRejected(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	if _, err := checkerFor(t, svc).HasActiveFactor(context.Background(), 0); err == nil {
		t.Fatal("expected error for zero userID")
	}
}

// TestHasActiveFactor_SeesOrphanedPrimary asserts the checker answers from
// the canonical primary records, not the per-user index: Add writes the
// primary before the index, so an enrollment whose index write failed
// leaves an active primary no index entry names. List misses it by design;
// the fail-closed checker must not.
func TestHasActiveFactor_SeesOrphanedPrimary(t *testing.T) {
	svc, kv := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	// Reproduce the partial-write state: primary present, user index gone.
	delete(kv.store, userIndexKey(7, "f1"))

	if got, err := svc.List(ctx, 7); err != nil || len(got) != 0 {
		t.Fatalf("List = %v,%v — precondition broken, index removal did not orphan the primary", got, err)
	}
	has, err := checkerFor(t, svc).HasActiveFactor(ctx, 7)
	if err != nil || !has {
		t.Fatalf("orphaned primary: has=%v err=%v, want true,nil", has, err)
	}
}

// TestHasActiveFactor_FailsClosedOnRecordReadError asserts a read failure on
// any canonical factor record surfaces as an error — never as "no factors".
// This is the contract List deliberately does not provide.
func TestHasActiveFactor_FailsClosedOnRecordReadError(t *testing.T) {
	base := newAFMockKV()
	kv := &failingGetKV{afMockKV: base, failKeys: map[string]error{}}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	ctx := context.Background()
	if err := svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	kv.failKeys[primaryKey("f1")] = errors.New("transient read failure")

	if _, err := checkerFor(t, svc).HasActiveFactor(ctx, 7); err == nil {
		t.Fatal("expected error on unreadable factor record, got nil")
	}
}

// parkingListKV parks the first List call until released, so the test can
// hold HasActiveFactor inside its critical section while a concurrent Add
// tries to enroll a factor.
type parkingListKV struct {
	*afMockKV
	parked  chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *parkingListKV) List(ctx context.Context, prefix string) ([]string, error) {
	p.once.Do(func() { close(p.parked) })
	<-p.release
	return p.afMockKV.List(ctx, prefix)
}

// TestHasActiveFactor_SerializedWithAdd asserts the checker holds the
// service mutation lock for its full scan: an Add racing the check cannot
// land its writes mid-scan. The checker is parked inside List while an Add
// for the same user runs concurrently; because Add serializes on the same
// mutex, the store must still hold no factor when the parked List finally
// executes, and the enrollment must land entirely after the answer.
func TestHasActiveFactor_SerializedWithAdd(t *testing.T) {
	kv := &parkingListKV{
		afMockKV: newAFMockKV(),
		parked:   make(chan struct{}),
		release:  make(chan struct{}),
	}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	ctx := context.Background()
	c := checkerFor(t, svc)

	hasCh := make(chan bool, 1)
	go func() {
		has, herr := c.HasActiveFactor(ctx, 7)
		if herr != nil {
			t.Errorf("HasActiveFactor: %v", herr)
		}
		hasCh <- has
	}()
	<-kv.parked // checker holds s.mu, parked inside List

	addCh := make(chan error, 1)
	go func() { addCh <- svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))) }()

	// Release the scan. If Add had bypassed the mutex, its primary record
	// could have landed during the park and the invariant below would trip.
	close(kv.release)
	has := <-hasCh
	if aerr := <-addCh; aerr != nil {
		t.Fatalf("Add: %v", aerr)
	}
	if has {
		// The checker held the lock first, so the Add must have been
		// excluded for the whole scan; seeing the factor means the write
		// interleaved mid-scan.
		t.Fatal("checker observed a factor written during its critical section")
	}

	// After the racing Add lands, the checker must see it.
	has, err = c.HasActiveFactor(ctx, 7)
	if err != nil || !has {
		t.Fatalf("post-add: has=%v err=%v, want true,nil", has, err)
	}
}

// TestHasActiveFactor_IgnoresOtherUsersFactors asserts another user's
// factors — active or revoked — never count toward this user.
func TestHasActiveFactor_IgnoresOtherUsersFactors(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 8, fido2Factor("f8", 8, []byte("k8"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	has, err := checkerFor(t, svc).HasActiveFactor(ctx, 7)
	if err != nil || has {
		t.Fatalf("cross-user: has=%v err=%v, want false,nil", has, err)
	}
}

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

// newFactorSetService builds the service over kv. The factor-set record is
// kept only when kv also has the guarded writes.
func newFactorSetService(t *testing.T, kv AuthFactorKV) UserAuthFactorServicer {
	t.Helper()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return svc
}

// noActive is the one-time-claim condition.
var noActive = auth.FactorAddCondition{NoActiveOfType: true}

// atVersion is the optimistic condition on version v.
func atVersion(v uint64) auth.FactorAddCondition {
	return auth.FactorAddCondition{ExpectedVersion: &v}
}

// assertConditionFailed requires err to be the typed condition refusal and
// returns it.
func assertConditionFailed(t *testing.T, err error) *auth.FactorConditionFailedError {
	t.Helper()
	if !errors.Is(err, auth.ErrFactorConditionFailed) {
		t.Fatalf("err = %v, want ErrFactorConditionFailed", err)
	}
	cfe, ok := errors.AsType[*auth.FactorConditionFailedError](err)
	if !ok {
		t.Fatalf("err = %T, want *auth.FactorConditionFailedError", err)
	}
	return cfe
}

// assertNoPrimary requires that no primary record exists for id.
func assertNoPrimary(t *testing.T, kv AuthFactorKV, id string) {
	t.Helper()
	raw, err := kv.Get(context.Background(), primaryKey(id))
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	if len(raw) != 0 {
		t.Fatalf("primary record of refused factor %s was left behind", id)
	}
}

// assertSetVersion requires userID's factor set to be at want.
func assertSetVersion(t *testing.T, svc UserAuthFactorServicer, userID, want uint64) {
	t.Helper()
	got, err := svc.FactorSetVersion(context.Background(), userID)
	if err != nil {
		t.Fatalf("FactorSetVersion: %v", err)
	}
	if got != want {
		t.Fatalf("FactorSetVersion = %d, want %d", got, want)
	}
}

func TestAddConditional_noActiveOfType_holds(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()

	version, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
	if err != nil {
		t.Fatalf("AddConditional: %v", err)
	}
	if version != 1 {
		t.Fatalf("version = %d, want 1", version)
	}
	assertSetVersion(t, svc, 7, 1)
	if _, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k1")); err != nil {
		t.Fatalf("LookupByCredentialKey after conditional add: %v", err)
	}

	// A different type is not held, so the same condition holds for it.
	if _, err := svc.AddConditional(ctx, 7, fido2Factor("f-2", 7, []byte("k2")), noActive); err != nil {
		t.Fatalf("AddConditional(fido2): %v", err)
	}
	assertSetVersion(t, svc, 7, 2)
}

func TestAddConditional_noActiveOfType_fails(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()

	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-2", 7, []byte("k2")), noActive)
	cfe := assertConditionFailed(t, err)
	if cfe.Condition != auth.FactorConditionNoActiveOfType || cfe.ExistingFactorID != "f-1" ||
		cfe.UserID != 7 || cfe.Type != auth.AuthFactorMTLS || cfe.CurrentVersion != 1 {
		t.Fatalf("refusal = %+v", cfe)
	}
	assertNoPrimary(t, kv, "f-2")
	assertSetVersion(t, svc, 7, 1)
	if _, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k2")); err == nil {
		t.Fatal("refused factor resolves by credential")
	}
	// The refused credential is not held: a later add of it succeeds.
	if err := svc.Remove(ctx, "f-1", true); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := svc.AddConditional(ctx, 7, mtlsFactor("f-3", 7, []byte("k2")), noActive); err != nil {
		t.Fatalf("AddConditional after revoke: %v", err)
	}
}

func TestAddConditional_revokedFactorDoesNotCount(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Add(ctx, 7, fido2Factor("f-2", 7, []byte("k2"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Remove(ctx, "f-1", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := svc.AddConditional(ctx, 7, mtlsFactor("f-3", 7, []byte("k3")), noActive); err != nil {
		t.Fatalf("AddConditional with only a revoked mtls factor: %v", err)
	}
}

func TestAddConditional_otherUserDoesNotCount(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	if err := svc.Add(ctx, 8, mtlsFactor("f-1", 8, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if _, err := svc.AddConditional(ctx, 7, mtlsFactor("f-2", 7, []byte("k2")), noActive); err != nil {
		t.Fatalf("AddConditional for a user holding nothing: %v", err)
	}
}

func TestAddConditional_expectedVersion(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()

	version, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), atVersion(0))
	if err != nil {
		t.Fatalf("AddConditional at version 0: %v", err)
	}
	if version != 1 {
		t.Fatalf("version = %d, want 1", version)
	}

	_, err = svc.AddConditional(ctx, 7, fido2Factor("f-2", 7, []byte("k2")), atVersion(0))
	cfe := assertConditionFailed(t, err)
	if cfe.Condition != auth.FactorConditionExpectedVersion || cfe.ExpectedVersion != 0 || cfe.CurrentVersion != 1 {
		t.Fatalf("refusal = %+v", cfe)
	}
	assertNoPrimary(t, kv, "f-2")

	version, err = svc.AddConditional(ctx, 7, fido2Factor("f-2", 7, []byte("k2")), atVersion(1))
	if err != nil {
		t.Fatalf("AddConditional at version 1: %v", err)
	}
	if version != 2 {
		t.Fatalf("version = %d, want 2", version)
	}
}

func TestAddConditional_bothConditions(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	// The version is checked first: a stale caller learns the set moved.
	both := atVersion(0)
	both.NoActiveOfType = true
	_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-2", 7, []byte("k2")), both)
	if cfe := assertConditionFailed(t, err); cfe.Condition != auth.FactorConditionExpectedVersion {
		t.Fatalf("condition = %q, want expected_version", cfe.Condition)
	}
	// At the right version the type check still refuses.
	both = atVersion(1)
	both.NoActiveOfType = true
	_, err = svc.AddConditional(ctx, 7, mtlsFactor("f-2", 7, []byte("k2")), both)
	if cfe := assertConditionFailed(t, err); cfe.Condition != auth.FactorConditionNoActiveOfType {
		t.Fatalf("condition = %q, want no_active_of_type", cfe.Condition)
	}
}

func TestAddConditional_invalidInput(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	cases := map[string]struct {
		userID uint64
		factor *auth.AuthFactor
		cond   auth.FactorAddCondition
	}{
		"empty condition": {userID: 7, factor: mtlsFactor("f-1", 7, []byte("k1"))},
		"zero user":       {userID: 0, factor: mtlsFactor("f-1", 0, []byte("k1")), cond: noActive},
		"nil factor":      {userID: 7, cond: noActive},
		"empty credential": {
			userID: 7, factor: mtlsFactor("f-1", 7, nil), cond: noActive,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := svc.AddConditional(ctx, tc.userID, tc.factor, tc.cond)
			if !errors.Is(err, auth.ErrInvalidFactor) {
				t.Fatalf("err = %v, want ErrInvalidFactor", err)
			}
		})
	}
	assertSetVersion(t, svc, 7, 0)
}

// plainFactorKV exposes only AuthFactorKV: a store with no guarded write.
type plainFactorKV struct {
	AuthFactorKV
}

func TestAddConditional_nonAtomicStoreRefused(t *testing.T) {
	kv := plainFactorKV{AuthFactorKV: kvstore.NewMemoryKVStore()}
	svc := newFactorSetService(t, kv)
	ctx := context.Background()

	_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
	if !errors.Is(err, ErrUserAuthFactorAtomicStoreRequired) {
		t.Fatalf("err = %v, want ErrUserAuthFactorAtomicStoreRequired", err)
	}
	if raw, _ := kv.Get(ctx, primaryKey("f-1")); len(raw) != 0 {
		t.Fatal("refused conditional add wrote a primary record")
	}
	if v, err := svc.FactorSetVersion(ctx, 7); err != nil || v != 0 {
		t.Fatalf("FactorSetVersion = %d, %v; want 0, nil (no record is kept)", v, err)
	}
	// Plain membership changes keep working without the record.
	if err := svc.Add(ctx, 7, mtlsFactor("f-2", 7, []byte("k2"))); err != nil {
		t.Fatalf("Add on a non-atomic store: %v", err)
	}
	if err := svc.Rotate(ctx, "f-2", mtlsFactor("f-3", 7, []byte("k3"))); err != nil {
		t.Fatalf("Rotate on a non-atomic store: %v", err)
	}
	if err := svc.Remove(ctx, "f-3", true); err != nil {
		t.Fatalf("Remove on a non-atomic store: %v", err)
	}
	if v, err := svc.FactorSetVersion(ctx, 7); err != nil || v != 0 {
		t.Fatalf("FactorSetVersion after the changes = %d, %v; want 0, nil", v, err)
	}
}

// notFoundStore reports an absent key the way the replicated KVServicer
// does: as *KeyNotFoundError rather than (nil, nil).
type notFoundStore struct {
	*kvstore.MemoryKVStore
}

func (s *notFoundStore) Get(ctx context.Context, key string) ([]byte, error) {
	raw, err := s.MemoryKVStore.Get(ctx, key)
	if err == nil && raw == nil {
		return nil, &KeyNotFoundError{Key: key}
	}
	return raw, err
}

func TestAddConditional_keyNotFoundIsAbsence(t *testing.T) {
	svc := newFactorSetService(t, &notFoundStore{MemoryKVStore: kvstore.NewMemoryKVStore()})
	ctx := context.Background()

	assertSetVersion(t, svc, 7, 0)
	if _, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive); err != nil {
		t.Fatalf("AddConditional: %v", err)
	}
	_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-2", 7, []byte("k2")), noActive)
	assertConditionFailed(t, err)
	assertSetVersion(t, svc, 7, 1)
}

func TestFactorSetVersion_zeroUser(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	if _, err := svc.FactorSetVersion(context.Background(), 0); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("err = %v, want ErrInvalidFactor", err)
	}
}

func TestFactorSetVersion_movesOnEveryMembershipChange(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	assertSetVersion(t, svc, 7, 0)
	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	assertSetVersion(t, svc, 7, 1)
	if err := svc.(AttestationRecorder).AddAttested(ctx, 7, fido2Factor("f-2", 7, []byte("k2")), auth.Unattested()); err != nil {
		t.Fatalf("AddAttested: %v", err)
	}
	assertSetVersion(t, svc, 7, 2)
	if err := svc.Remove(ctx, "f-1", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	assertSetVersion(t, svc, 7, 3)
	if err := svc.Rotate(ctx, "f-2", fido2Factor("f-3", 0, []byte("k3"))); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	assertSetVersion(t, svc, 7, 4)
	// Relabel is not a membership change.
	if err := svc.Relabel(ctx, "f-3", "renamed"); err != nil {
		t.Fatalf("Relabel: %v", err)
	}
	assertSetVersion(t, svc, 7, 4)
}

func TestAddConditional_rotatedFactorCounts(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Rotate(ctx, "f-1", mtlsFactor("f-2", 0, []byte("k2"))); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-3", 7, []byte("k3")), noActive)
	if cfe := assertConditionFailed(t, err); cfe.ExistingFactorID != "f-2" {
		t.Fatalf("existing factor = %q, want the rotated-in f-2", cfe.ExistingFactorID)
	}
}

// writeUnrecordedFactor stores a factor the way a node that predates the
// factor-set record did: primary and user index, no record.
func writeUnrecordedFactor(t *testing.T, kv AuthFactorKV, f *auth.AuthFactor) {
	t.Helper()
	ctx := context.Background()
	data, err := json.Marshal(f)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := kv.Put(ctx, primaryKey(f.ID), data); err != nil {
		t.Fatalf("Put primary: %v", err)
	}
	if err := kv.Put(ctx, userIndexKey(f.UserID, f.ID), []byte(f.ID)); err != nil {
		t.Fatalf("Put index: %v", err)
	}
}

func TestAddConditional_legacyFactorWithoutRecordCounts(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()

	writeUnrecordedFactor(t, kv, mtlsFactor("legacy", 7, []byte("k0")))
	assertSetVersion(t, svc, 7, 0)

	_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
	cfe := assertConditionFailed(t, err)
	if cfe.ExistingFactorID != "legacy" || cfe.CurrentVersion != 0 {
		t.Fatalf("refusal = %+v, want the legacy factor at version 0", cfe)
	}
}

func TestAddConditional_indexEntryForeignOrMissingIgnored(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()

	// An index entry naming no primary, and one naming another user's
	// factor, are not active factors of user 7.
	if err := kv.Put(ctx, userIndexKey(7, "gone"), []byte("gone")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	foreign := mtlsFactor("foreign", 8, []byte("k8"))
	writeUnrecordedFactor(t, kv, foreign)
	if err := kv.Put(ctx, userIndexKey(7, "foreign"), []byte("foreign")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive); err != nil {
		t.Fatalf("AddConditional: %v", err)
	}
}

// contendedStore refuses every guarded create and swap of the factor-set
// record, as if another change always committed first.
type contendedStore struct {
	*kvstore.MemoryKVStore
}

func (s *contendedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if strings.HasPrefix(key, userFactorSetPrefix) {
		return false, nil
	}
	return s.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func (s *contendedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if strings.HasPrefix(key, userFactorSetPrefix) {
		return false, nil
	}
	return s.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
}

func TestAddConditional_contended(t *testing.T) {
	kv := &contendedStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	svc := newFactorSetService(t, kv)

	_, err := svc.AddConditional(context.Background(), 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
	if !errors.Is(err, ErrFactorSetContended) {
		t.Fatalf("err = %v, want ErrFactorSetContended", err)
	}
	contended, ok := errors.AsType[*FactorSetContendedError](err)
	if !ok || contended.UserID != 7 || contended.Attempts != factorSetCommitAttempts {
		t.Fatalf("err = %+v", err)
	}
	if !strings.Contains(err.Error(), strconv.Itoa(factorSetCommitAttempts)) {
		t.Fatalf("Error() = %q, want the attempt count", err.Error())
	}
	assertNoPrimary(t, kv, "f-1")

	// A plain Add over the same store is refused the same way: its
	// membership could not be committed.
	if err := svc.Add(context.Background(), 7, mtlsFactor("f-2", 7, []byte("k2"))); !errors.Is(err, ErrFactorSetContended) {
		t.Fatalf("Add err = %v, want ErrFactorSetContended", err)
	}
}

// faultStore fails the reads and guarded writes named by its fields.
type faultStore struct {
	*kvstore.MemoryKVStore
	getPrefix  string
	listPrefix string
	putPrefix  string
	casErr     error
}

func (s *faultStore) Put(ctx context.Context, key string, value []byte) error {
	if s.putPrefix != "" && strings.HasPrefix(key, s.putPrefix) {
		return errFaultInjected
	}
	return s.MemoryKVStore.Put(ctx, key, value)
}

var errFaultInjected = errors.New("fault injected")

func (s *faultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.getPrefix != "" && strings.HasPrefix(key, s.getPrefix) {
		return nil, errFaultInjected
	}
	return s.MemoryKVStore.Get(ctx, key)
}

func (s *faultStore) List(ctx context.Context, prefix string) ([]string, error) {
	if s.listPrefix != "" && strings.HasPrefix(prefix, s.listPrefix) {
		return nil, errFaultInjected
	}
	return s.MemoryKVStore.List(ctx, prefix)
}

func (s *faultStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if s.casErr != nil && strings.HasPrefix(key, userFactorSetPrefix) {
		return false, s.casErr
	}
	if s.putPrefix != "" && strings.HasPrefix(key, s.putPrefix) {
		return false, errFaultInjected
	}
	return s.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func TestAddConditional_storeFaultsFailTheCall(t *testing.T) {
	cases := map[string]*faultStore{
		"record read":       {getPrefix: userFactorSetPrefix},
		"primary read":      {getPrefix: userFactorPrimaryPrefix},
		"user index list":   {listPrefix: userIndexPrefix(7)},
		"guarded write err": {casErr: errFaultInjected},
	}
	for name, kv := range cases {
		t.Run(name, func(t *testing.T) {
			kv.MemoryKVStore = kvstore.NewMemoryKVStore()
			ctx := context.Background()
			if kv.getPrefix == userFactorPrimaryPrefix {
				// The primary read only happens for an id the set names.
				writeUnrecordedFactor(t, kv.MemoryKVStore, mtlsFactor("legacy", 7, []byte("k0")))
			}
			svc := newFactorSetService(t, kv)
			_, err := svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
			if !errors.Is(err, errFaultInjected) {
				t.Fatalf("err = %v, want the injected fault", err)
			}
		})
	}
}

// TestAddConditional_writeFaultsFailTheCall pins that a failed write on
// either side of the guarded commit -- the primary before it, the indexes
// after it -- fails the add rather than reporting a version.
func TestAddConditional_writeFaultsFailTheCall(t *testing.T) {
	spki := []byte("spki-1")
	cases := map[string]string{
		"primary write":      userFactorPrimaryPrefix,
		"user index write":   userIndexPrefix(7),
		"lookup index write": lookupKeyFor(auth.AuthFactorMTLS, []byte("k1")),
		"spki index write":   lookupKeyFor(auth.AuthFactorMTLS, spki),
	}
	for name, prefix := range cases {
		t.Run(name, func(t *testing.T) {
			kv := &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore(), putPrefix: prefix}
			svc := newFactorSetService(t, kv)
			factor := mtlsFactor("f-1", 7, []byte("k1"))
			factor.SPKICredential = spki
			version, err := svc.AddConditional(context.Background(), 7, factor, noActive)
			if !errors.Is(err, errFaultInjected) || version != 0 {
				t.Fatalf("AddConditional = %d, %v; want 0 and the injected fault", version, err)
			}
		})
	}
}

// TestRemove_failedMembershipCommitFailsTheCall pins that a removal whose
// factor-set commit fails reports the failure rather than a success that
// left the version where it was.
func TestRemove_failedMembershipCommitFailsTheCall(t *testing.T) {
	kv := &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	kv.getPrefix = userFactorSetPrefix
	if err := svc.Remove(ctx, "f-1", true); !errors.Is(err, errFaultInjected) {
		t.Fatalf("Remove = %v, want the injected fault", err)
	}
	kv.getPrefix = ""
	if v, err := svc.FactorSetVersion(ctx, 7); err != nil || v != 1 {
		t.Fatalf("FactorSetVersion = %d, %v; want 1, the removal never committed", v, err)
	}
}

func TestFactorSetVersion_readFault(t *testing.T) {
	kv := &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore(), getPrefix: userFactorSetPrefix}
	svc := newFactorSetService(t, kv)
	if _, err := svc.FactorSetVersion(context.Background(), 7); !errors.Is(err, errFaultInjected) {
		t.Fatalf("err = %v, want the injected fault", err)
	}
}

func TestAddConditional_undecodableRecordsFailClosed(t *testing.T) {
	cases := map[string]func(kv *kvstore.MemoryKVStore) string{
		"factor-set record": func(kv *kvstore.MemoryKVStore) string {
			_ = kv.Put(context.Background(), factorSetKey(7), []byte("{not json"))
			return factorSetKey(7)
		},
		"indexed primary": func(kv *kvstore.MemoryKVStore) string {
			_ = kv.Put(context.Background(), primaryKey("bad"), []byte("{not json"))
			_ = kv.Put(context.Background(), userIndexKey(7, "bad"), []byte("bad"))
			return primaryKey("bad")
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			kv := kvstore.NewMemoryKVStore()
			key := seed(kv)
			svc := newFactorSetService(t, kv)
			_, err := svc.AddConditional(context.Background(), 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
			decodeErr, ok := errors.AsType[*FactorSetDecodeError](err)
			if !ok {
				t.Fatalf("err = %v, want *FactorSetDecodeError", err)
			}
			if decodeErr.Key != key || decodeErr.Unwrap() == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("decode error = %+v", decodeErr)
			}
		})
	}
}

func TestFactorSetVersion_undecodableRecord(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	if err := kv.Put(context.Background(), factorSetKey(7), []byte("[]")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	svc := newFactorSetService(t, kv)
	if _, err := svc.FactorSetVersion(context.Background(), 7); !errors.As(err, new(*FactorSetDecodeError)) {
		t.Fatalf("err = %v, want *FactorSetDecodeError", err)
	}
}

// raceConditionalAdds runs n conditional adds of one factor type for user 7,
// each through its OWN service instance over the shared store -- the shape of
// n nodes over one replicated store, where no in-process mutex orders them --
// and returns how many succeeded and the refusals.
func raceConditionalAdds(t *testing.T, kv AuthFactorKV, n int, cond auth.FactorAddCondition) (int, []error) {
	t.Helper()
	svcs := make([]UserAuthFactorServicer, n)
	for i := range svcs {
		svcs[i] = newFactorSetService(t, kv)
	}
	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		errs  = make([]error, n)
	)
	for i := range n {
		wg.Go(func() {
			<-start
			id := "race-" + strconv.Itoa(i)
			_, errs[i] = svcs[i].AddConditional(context.Background(), 7, mtlsFactor(id, 7, []byte(id)), cond)
		})
	}
	close(start)
	wg.Wait()

	wins := 0
	var refusals []error
	for _, err := range errs {
		if err == nil {
			wins++
			continue
		}
		refusals = append(refusals, err)
	}
	return wins, refusals
}

func TestAddConditional_concurrentClaimsExactlyOneWins(t *testing.T) {
	const n = 32
	conds := map[string]auth.FactorAddCondition{
		"no active of type": noActive,
		"expected version":  atVersion(0),
	}
	for name, cond := range conds {
		t.Run(name, func(t *testing.T) {
			kv := kvstore.NewMemoryKVStore()
			wins, refusals := raceConditionalAdds(t, kv, n, cond)
			if wins != 1 {
				t.Fatalf("%d conditional adds succeeded, want exactly 1", wins)
			}
			for _, err := range refusals {
				if !errors.Is(err, auth.ErrFactorConditionFailed) {
					t.Fatalf("loser err = %v, want ErrFactorConditionFailed", err)
				}
			}

			svc := newFactorSetService(t, kv)
			factors, err := svc.List(context.Background(), 7)
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(factors) != 1 {
				t.Fatalf("List = %d factors, want the one winner", len(factors))
			}
			// Every loser's primary was released.
			for i := range n {
				if id := "race-" + strconv.Itoa(i); id != factors[0].ID {
					assertNoPrimary(t, kv, id)
				}
			}
			assertSetVersion(t, svc, 7, 1)
		})
	}
}

func TestRoutingAddConditional(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	ctx := ctxFor("acme")

	version, err := h.svc.AddConditional(ctx, 7, mtlsFactor("f-1", 7, []byte("k1")), noActive)
	if err != nil {
		t.Fatalf("AddConditional: %v", err)
	}
	if version != 1 {
		t.Fatalf("version = %d, want 1", version)
	}
	got, err := h.svc.FactorSetVersion(ctx, 7)
	if err != nil || got != 1 {
		t.Fatalf("FactorSetVersion = %d, %v; want 1", got, err)
	}
	_, err = h.svc.AddConditional(ctx, 7, mtlsFactor("f-2", 7, []byte("k2")), noActive)
	assertConditionFailed(t, err)

	// The record lives in the tenant's keyspace, not at the shared root.
	if raw, _ := h.shared.Get(context.Background(), factorSetKey(7)); len(raw) != 0 {
		t.Fatal("factor-set record written at the shared root")
	}
}

func TestRoutingAddConditional_zeroUser(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	ctx := ctxFor("acme")

	if _, err := h.svc.AddConditional(ctx, 0, mtlsFactor("f-1", 0, []byte("k1")), noActive); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("AddConditional err = %v, want ErrInvalidFactor", err)
	}
	if _, err := h.svc.FactorSetVersion(ctx, 0); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("FactorSetVersion err = %v, want ErrInvalidFactor", err)
	}
}

// TestRoutingAddConditional_refusesAnotherTenantsUser pins that the
// conditional add and the version read route exactly as Add and List do: a
// caller not admitted to the owning tenant is refused the write and reads its
// own tenant, where the user holds nothing.
func TestRoutingAddConditional_refusesAnotherTenantsUser(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	owners, err := tenant.NewResolvedIdentityIndex(h.res)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	// Customer tenants are isolated (ruling 1897) and claim their users in
	// their own homes; the system index names the system tenant's users, so
	// one of them is the user another tenant must not reach.
	if _, err := owners.Record(context.Background(), tenant.IdentityUser, tenant.IdentityID(55), tenantid.System); err != nil {
		t.Fatalf("Record: %v", err)
	}
	owner := context.Background()
	if _, err := h.svc.AddConditional(owner, 55, mtlsFactor("f-1", 55, []byte("k1")), noActive); err != nil {
		t.Fatalf("owning tenant AddConditional: %v", err)
	}

	_, err = h.svc.AddConditional(ctxFor("globex"), 55, mtlsFactor("f-2", 55, []byte("k2")), noActive)
	if _, ok := errors.AsType[*tenant.CrossTenantDeniedError](err); !ok {
		t.Fatalf("foreign AddConditional = %v, want *tenant.CrossTenantDeniedError", err)
	}
	if version, err := h.svc.FactorSetVersion(ctxFor("globex"), 55); err != nil || version != 0 {
		t.Fatalf("foreign FactorSetVersion = %d, %v; want 0 from its own tenant", version, err)
	}
	if version, err := h.svc.FactorSetVersion(owner, 55); err != nil || version != 1 {
		t.Fatalf("owning FactorSetVersion = %d, %v; want 1, the refused add committed nothing", version, err)
	}
}

func TestAddAuthFactor_withoutConditionAddsPlainly(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	for i, key := range []string{"k1", "k2"} {
		id := "f-" + strconv.Itoa(i)
		version, err := AddAuthFactor(ctx, svc, 7, mtlsFactor(id, 7, []byte(key)), nil)
		if err != nil || version != 0 {
			t.Fatalf("AddAuthFactor(%s) = %d, %v; want 0, nil", id, version, err)
		}
	}
	// Two active mTLS factors: no condition was applied to the second.
	factors, err := svc.List(ctx, 7)
	if err != nil || len(factors) != 2 {
		t.Fatalf("List = %d factors, %v; want 2", len(factors), err)
	}
}

func TestAddAuthFactor_withConditionIsGuarded(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	version, err := AddAuthFactor(ctx, svc, 7, mtlsFactor("f-1", 7, []byte("k1")), &noActive)
	if err != nil || version != 1 {
		t.Fatalf("AddAuthFactor = %d, %v; want 1, nil", version, err)
	}
	_, err = AddAuthFactor(ctx, svc, 7, mtlsFactor("f-2", 7, []byte("k2")), &noActive)
	if cfe := assertConditionFailed(t, err); cfe.ExistingFactorID != "f-1" {
		t.Fatalf("refusal = %+v, want it to name f-1", cfe)
	}
	stale := atVersion(0)
	_, err = AddAuthFactor(ctx, svc, 7, fido2Factor("f-3", 7, []byte("k3")), &stale)
	if cfe := assertConditionFailed(t, err); cfe.ExpectedVersion != 0 || cfe.CurrentVersion != 1 {
		t.Fatalf("refusal = %+v, want expected 0 current 1", cfe)
	}
}

func TestListAuthFactors_returnsVersionWithFactors(t *testing.T) {
	svc := newFactorSetService(t, kvstore.NewMemoryKVStore())
	ctx := context.Background()

	factors, version, err := ListAuthFactors(ctx, svc, 7)
	if err != nil || len(factors) != 0 || version != 0 {
		t.Fatalf("ListAuthFactors(empty) = %d, %d, %v; want 0, 0, nil", len(factors), version, err)
	}
	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	factors, version, err = ListAuthFactors(ctx, svc, 7)
	if err != nil || len(factors) != 1 || version != 1 {
		t.Fatalf("ListAuthFactors = %d, %d, %v; want 1, 1, nil", len(factors), version, err)
	}
	// The listed version is the one a guarded add expects.
	if _, err := svc.AddConditional(ctx, 7, fido2Factor("f-2", 7, []byte("k2")), atVersion(version)); err != nil {
		t.Fatalf("AddConditional at the listed version: %v", err)
	}
}

func TestListAuthFactors_nonAtomicStoreListsAtVersionZero(t *testing.T) {
	svc := newFactorSetService(t, plainFactorKV{AuthFactorKV: kvstore.NewMemoryKVStore()})
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("f-1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	factors, version, err := ListAuthFactors(ctx, svc, 7)
	if err != nil || len(factors) != 1 || version != 0 {
		t.Fatalf("ListAuthFactors = %d, %d, %v; want 1, 0, nil", len(factors), version, err)
	}
}

func TestListAuthFactors_errors(t *testing.T) {
	ctx := context.Background()
	if _, _, err := ListAuthFactors(ctx, newFactorSetService(t, kvstore.NewMemoryKVStore()), 0); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("zero user: err = %v, want ErrInvalidFactor", err)
	}
	faulty := newFactorSetService(t, &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore(), getPrefix: userFactorSetPrefix})
	if _, _, err := ListAuthFactors(ctx, faulty, 7); !errors.Is(err, errFaultInjected) {
		t.Fatalf("version fault: err = %v, want the injected fault", err)
	}
	listFaulty := newFactorSetService(t, &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore(), listPrefix: userIndexPrefix(7)})
	if _, _, err := ListAuthFactors(ctx, listFaulty, 7); !errors.Is(err, errFaultInjected) {
		t.Fatalf("list fault: err = %v, want the injected fault", err)
	}
}
