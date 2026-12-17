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
	"context"
	"errors"
	"testing"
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
	svc, err := NewStore(kv, &fixedIDGen{id: 42})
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

	// The refused create gave back every handle it claimed.
	if _, err := svc.GetUserByUsername(ctx, tenantID, "provisioner"); err == nil {
		t.Error("GetUserByUsername(provisioner) succeeded after a refused create")
	}
	if _, err := svc.GetUserByEmail(ctx, tenantID, "provisioner@example.com"); err == nil {
		t.Error("GetUserByEmail(provisioner@example.com) succeeded after a refused create")
	}
	list, err := svc.ListUsers(ctx, &ListUsersRequest{TenantID: tenantID})
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	if len(list.Users) != 1 {
		t.Errorf("ListUsers = %d users, want 1", len(list.Users))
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
