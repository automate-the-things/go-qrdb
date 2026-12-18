// Copyright (c) 2026 Jeremy Hahn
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

package user

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestCreateUser_Sequential_TakenIDRefused reproduces go-qrdb#2608: two
// creates handed the same generated id, with different usernames, in a
// store that takes no identity claim — the shape of an isolated tenant,
// whose records live in its home store and are never entered in the system
// identity index. The second create must be refused with UserIDExistsError
// and leave the first user's record, and its indexes, exactly as they were;
// before the fix it overwrote the primary record and reported success, so
// GetUser on the second user's id returned the second record and the first
// user's username resolved to it.
func TestCreateUser_Sequential_TakenIDRefused(t *testing.T) {
	kv := newMemKVStore()
	gen := &fixedIDGen{id: 42}
	svc, err := NewStore(kv, gen)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	const tenantID = "acme"

	first, err := svc.CreateUser(ctx, &CreateUserRequest{
		Username:             "tenant-so",
		TenantID:             tenantID,
		WithoutEmailLoginKey: true,
	})
	if err != nil {
		t.Fatalf("CreateUser(first): %v", err)
	}
	if first.ID != 42 {
		t.Fatalf("first.ID = %d, want 42", first.ID)
	}

	_, err = svc.CreateUser(ctx, &CreateUserRequest{
		Username: "provisioner",
		Email:    "provisioner@example.com",
		TenantID: tenantID,
	})
	var target *UserIDExistsError
	if !errors.As(err, &target) {
		t.Fatalf("CreateUser(taken id): got %T, want *UserIDExistsError: %v", err, err)
	}
	if target.ID != 42 || target.TenantID != tenantID {
		t.Errorf("UserIDExistsError = %+v, want ID 42 in tenant %q", target, tenantID)
	}

	got, err := svc.GetUser(ctx, 42)
	if err != nil {
		t.Fatalf("GetUser(42): %v", err)
	}
	if got.Username != "tenant-so" {
		t.Fatalf("GetUser(42).Username = %q, want the first user %q", got.Username, "tenant-so")
	}
	assertUserFullyIndexed(t, svc, tenantID, "tenant-so", 42)

	// The refused create left no handle behind. GetUserByUsername and
	// GetUserByEmail check the handle against the primary record, so a leaked
	// index entry naming id 42 would read as not found there too: the raw
	// index keys are checked, and a create with both handles and a fresh id
	// must succeed (go-qrdb#2628).
	for _, key := range []string{
		usernameIndexKey(tenantID, "provisioner"),
		emailIndexKey(tenantID, "provisioner@example.com"),
	} {
		if v, _ := kv.Get(ctx, key); v != nil {
			t.Errorf("index key %q left behind by a refused create", key)
		}
	}
	gen.id = 43
	second, err := svc.CreateUser(ctx, &CreateUserRequest{
		Username: "provisioner",
		Email:    "provisioner@example.com",
		TenantID: tenantID,
	})
	if err != nil {
		t.Fatalf("CreateUser(both handles, fresh id): %v", err)
	}
	assertUserFullyIndexed(t, svc, tenantID, "provisioner", second.ID)
	list, err := svc.ListUsers(ctx, &ListUsersRequest{TenantID: tenantID})
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	if len(list.Users) != 2 {
		t.Errorf("ListUsers = %d users, want 2", len(list.Users))
	}
}

// TestCreateUser_Sequential_TakenIDKeepsAdoptedEmail covers the interleaving
// go-qrdb#2628 names: a create handed an id already in use, and an update of
// the existing user to the email the create asks for. When the create claimed
// its handles before writing its primary record, the update (run here at the
// instant the create's email claim landed) found its own id in the email index
// and committed; the refused create's rollback then compare-and-deleted that
// index entry, which named the same id, and the updated user lost its email
// login. The create now fences the id with its primary record before claiming
// anything, so it is refused with nothing claimed and the update's email index
// entry survives.
func TestCreateUser_Sequential_TakenIDKeepsAdoptedEmail(t *testing.T) {
	kv := newMemKVStore()
	svc, err := NewStore(kv, &fixedIDGen{id: 42})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	const tenantID = "acme"
	const email = "shared@example.com"

	if _, err := svc.CreateUser(ctx, &CreateUserRequest{
		Username:             "tenant-so",
		TenantID:             tenantID,
		WithoutEmailLoginKey: true,
	}); err != nil {
		t.Fatalf("CreateUser(first): %v", err)
	}

	emailKey := emailIndexKey(tenantID, email)
	updated := false
	update := func() {
		updated = true
		if _, err := svc.UpdateUser(ctx, &UpdateUserRequest{ID: 42, Email: email}); err != nil {
			t.Errorf("UpdateUser(42, email): %v", err)
		}
	}
	kv.afterPutIfAbsent = func(key string, stored bool) {
		if key == emailKey && stored && !updated {
			update()
		}
	}

	_, err = svc.CreateUser(ctx, &CreateUserRequest{
		Username: "provisioner",
		Email:    email,
		TenantID: tenantID,
	})
	var target *UserIDExistsError
	if !errors.As(err, &target) {
		t.Fatalf("CreateUser(taken id): got %T, want *UserIDExistsError: %v", err, err)
	}
	kv.afterPutIfAbsent = nil
	if !updated {
		update()
	}

	if v, _ := kv.Get(ctx, emailKey); v == nil {
		t.Fatal("email index key deleted: the updated user lost its email login")
	}
	got, err := svc.GetUserByEmail(ctx, tenantID, email)
	if err != nil {
		t.Fatalf("GetUserByEmail(%q): %v", email, err)
	}
	if got.ID != 42 || got.Username != "tenant-so" {
		t.Errorf("GetUserByEmail = id %d %q, want id 42 tenant-so", got.ID, got.Username)
	}
}

// TestCreateUser_Atomic_OccupiedPrimaryRefused: an atomic create handed an id
// whose primary record exists with NO identity claim naming it (the record of
// a tenant whose users live in its home store, or any record written before a
// claim), with fresh handles. Only the primary-key guard of the batch can
// refuse it: the claim and handle guards all pass. It must be refused with
// UserIDExistsError, leave the primary bytes as they were, and write no claim
// and no index (go-qrdb#2628).
func TestCreateUser_Atomic_OccupiedPrimaryRefused(t *testing.T) {
	kv := newMemKVStore()
	idx, err := tenant.NewIdentityIndex(kv)
	if err != nil {
		t.Fatalf("tenant.NewIdentityIndex: %v", err)
	}
	svc, err := NewStore(kv, &fixedIDGen{id: 42}, WithIdentityIndex(idx), WithAtomicIdentity(),
		WithReconcilePolling(time.Millisecond, 50*time.Millisecond))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	const tenantID = "acme"
	seeded := []byte(`{"id":42,"username":"tenant-so","tenant_id":"acme"}`)
	if err := kv.Put(ctx, primaryKey(42), seeded); err != nil {
		t.Fatalf("seed primary: %v", err)
	}

	_, err = svc.CreateUser(ctx, &CreateUserRequest{
		Username: "provisioner",
		Email:    "provisioner@example.com",
		TenantID: tenantID,
	})
	var target *UserIDExistsError
	if !errors.As(err, &target) {
		t.Fatalf("CreateUser(occupied primary): got %T, want *UserIDExistsError: %v", err, err)
	}
	if got, _ := kv.Get(ctx, primaryKey(42)); !bytes.Equal(got, seeded) {
		t.Errorf("primary record changed: %s", got)
	}
	if _, held, lerr := idx.Lookup(ctx, tenant.IdentityUser, identityID(42)); lerr != nil || held {
		t.Errorf("identity claim for 42: held=%v err=%v, want none", held, lerr)
	}
	for _, key := range []string{
		usernameIndexKey(tenantID, "provisioner"),
		emailIndexKey(tenantID, "provisioner@example.com"),
		tenantIndexKey(tenantID, 42),
	} {
		if v, _ := kv.Get(ctx, key); v != nil {
			t.Errorf("key %q written by a refused create", key)
		}
	}
}
