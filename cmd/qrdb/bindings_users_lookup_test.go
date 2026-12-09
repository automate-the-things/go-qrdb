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

//go:build !integration

package main

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// activatingUserService is a mockUserService that also activates pending
// accounts (user.PendingActivator), the seam UserBinding.ActivatePending
// reaches through the embedded transport.
type activatingUserService struct {
	*mockUserService
	activateFn func(ctx context.Context, id uint64) (*user.User, error)
}

func (m *activatingUserService) ActivatePending(ctx context.Context, id uint64) (*user.User, error) {
	return m.activateFn(ctx, id)
}

var _ user.PendingActivator = (*activatingUserService)(nil)

func TestUserBinding_ActivatePending_Success(t *testing.T) {
	var got uint64
	svc := &activatingUserService{
		mockUserService: &mockUserService{},
		activateFn: func(_ context.Context, id uint64) (*user.User, error) {
			got = id
			return &user.User{ID: id, Username: "pending-alice", TenantID: "default", Lifecycle: user.LifecycleActive}, nil
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	u, err := b.ActivatePending("1001")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if got != 1001 {
		t.Fatalf("ActivatePending got id %d, want 1001", got)
	}
	if u.Lifecycle != string(user.LifecycleActive) {
		t.Fatalf("lifecycle = %q, want active", u.Lifecycle)
	}
}

func TestUserBinding_ActivatePending_NotPending(t *testing.T) {
	svc := &activatingUserService{
		mockUserService: &mockUserService{},
		activateFn: func(_ context.Context, _ uint64) (*user.User, error) {
			return nil, errors.New("account is not pending")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if _, err := b.ActivatePending("1001"); err == nil {
		t.Fatal("expected an error activating an account that is not pending")
	}
}

func TestUserBinding_ActivatePending_InvalidID(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	var ide *InvalidUserIDError
	if _, err := b.ActivatePending("not-a-number"); !errors.As(err, &ide) {
		t.Fatalf("expected InvalidUserIDError, got: %T: %v", err, err)
	}
}

func TestUserBinding_GetByUsername(t *testing.T) {
	var gotTenant, gotName string
	svc := &mockUserService{
		getByName: func(_ context.Context, tenantID, username string) (*user.User, error) {
			gotTenant, gotName = tenantID, username
			return &user.User{ID: 7, Username: username, TenantID: tenantID, Lifecycle: user.LifecycleActive}, nil
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	u, err := b.GetByUsername("acme", "alice")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if gotTenant != "acme" || gotName != "alice" {
		t.Fatalf("GetUserByUsername got (%q, %q), want (acme, alice)", gotTenant, gotName)
	}
	if u.Username != "alice" {
		t.Fatalf("username = %q, want alice", u.Username)
	}
}

func TestUserBinding_GetByUsername_ServiceError(t *testing.T) {
	svc := &mockUserService{
		getByName: func(_ context.Context, _, _ string) (*user.User, error) {
			return nil, errors.New("user not found")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if _, err := b.GetByUsername("", "nobody"); err == nil {
		t.Fatal("expected error from GetByUsername")
	}
}

func TestUserBinding_GetByEmail(t *testing.T) {
	var gotTenant, gotEmail string
	svc := &mockUserService{
		getByEmail: func(_ context.Context, tenantID, email string) (*user.User, error) {
			gotTenant, gotEmail = tenantID, email
			return &user.User{ID: 8, Username: "bob", Email: email, TenantID: tenantID, Lifecycle: user.LifecycleActive}, nil
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	u, err := b.GetByEmail("", "bob@example.com")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if gotTenant != "" || gotEmail != "bob@example.com" {
		t.Fatalf("GetUserByEmail got (%q, %q), want (\"\", bob@example.com)", gotTenant, gotEmail)
	}
	if u.Username != "bob" {
		t.Fatalf("username = %q, want bob", u.Username)
	}
}

func TestUserBinding_GetByEmail_ServiceError(t *testing.T) {
	svc := &mockUserService{
		getByEmail: func(_ context.Context, _, _ string) (*user.User, error) {
			return nil, errors.New("user not found")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if _, err := b.GetByEmail("", "nobody@example.com"); err == nil {
		t.Fatal("expected error from GetByEmail")
	}
}
