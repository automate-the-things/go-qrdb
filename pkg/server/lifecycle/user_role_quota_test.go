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

package lifecycle_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

func createAccount(ctx context.Context, node *lifecycle.Node, name string) (*user.User, error) {
	return node.User.CreateUser(ctx, &user.CreateUserRequest{Username: name, TenantID: "acme", WithoutEmailLoginKey: true})
}

func createCustomRole(ctx context.Context, node *lifecycle.Node, name string) (*role.Role, error) {
	return node.Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name: name, TenantID: "acme",
		Permissions: []permission.Permission{permission.UsersRead},
	})
}

func heldUsers(t *testing.T, ctx context.Context, node *lifecycle.Node) int64 {
	t.Helper()
	resp, err := node.User.ListUsers(ctx, &user.ListUsersRequest{TenantID: "acme", PageSize: 100})
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	return int64(len(resp.Users))
}

func setLimits(t *testing.T, node *lifecycle.Node, limits *quota.Quotas) {
	t.Helper()
	if _, err := node.Tenant.UpdateQuotas(context.Background(), "acme", limits); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
}

func TestUserQuota_CreatePastTheLimitIsRefusedUntilADelete(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{})
	held := heldUsers(t, ctx, node)
	setLimits(t, node, &quota.Quotas{MaxUsers: new(int64(held + 1))})

	one, err := createAccount(ctx, node, "one")
	if err != nil {
		t.Fatalf("create one: %v", err)
	}
	_, err = createAccount(ctx, node, "two")
	wantExceeded(t, err, quota.ResourceUsers)
	if _, err := node.User.GetUserByUsername(ctx, "acme", "two"); err == nil {
		t.Fatal("the refused account exists")
	}
	if got := heldUsers(t, ctx, node); got != held+1 {
		t.Fatalf("accounts = %d, want %d", got, held+1)
	}
	var taken *user.UsernameExistsError
	if _, err := createAccount(ctx, node, "one"); !errors.As(err, &taken) {
		t.Fatalf("a repeated create at the limit = %v, want *user.UsernameExistsError", err)
	}
	wantUsage(t, node, quota.ResourceUsers, held+1)

	if err := node.User.DeleteUser(ctx, one.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	_ = node.User.DeleteUser(ctx, one.ID)
	wantUsage(t, node, quota.ResourceUsers, held)
	if _, err := createAccount(ctx, node, "two"); err != nil {
		t.Fatalf("create after the delete: %v", err)
	}
}

// Invitation and open registration create accounts of their own accord, so
// both are held to the limit.
func TestUserQuota_InvitationAndRegistrationAreHeldToTheLimit(t *testing.T) {
	node, ctx := newQuotaTenantOn(t, buildSealedSeamNode(t, lifecycle.Infra{RegistrationMode: "open"}), &quota.Quotas{})
	if _, err := createAccount(ctx, node, "one"); err != nil {
		t.Fatalf("create: %v", err)
	}
	held := heldUsers(t, ctx, node)
	setLimits(t, node, &quota.Quotas{MaxUsers: new(int64(held))})

	_, err := node.Invitations.InviteUser(ctx, &service.InviteUserRequest{TenantID: "acme", Username: "invited"})
	wantExceeded(t, err, quota.ResourceUsers)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "registered"}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	_, err = node.Registration.Register(context.Background(), &service.RegistrationRequest{
		TenantID: "acme", Username: "registered",
		CSRPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}),
	})
	wantExceeded(t, err, quota.ResourceUsers)
	if got := heldUsers(t, ctx, node); got != held {
		t.Fatalf("accounts = %d, want %d", got, held)
	}
}

func TestUserQuota_AFailedCreateGivesItsSlotBack(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxUsers: new(int64(-1))})
	if _, err := createAccount(ctx, node, "one"); err != nil {
		t.Fatalf("create: %v", err)
	}
	held := heldUsers(t, ctx, node)
	var taken *user.UsernameExistsError
	if _, err := createAccount(ctx, node, "one"); !errors.As(err, &taken) {
		t.Fatalf("a repeated create = %v, want *user.UsernameExistsError", err)
	}
	wantUsage(t, node, quota.ResourceUsers, held)
}

func TestUserQuota_ConcurrentCreatesTakeTheLastSlotOnce(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{})
	held := heldUsers(t, ctx, node)
	setLimits(t, node, &quota.Quotas{MaxUsers: new(int64(held + 1))})
	errs := make([]error, 4)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			<-start
			_, errs[i] = createAccount(ctx, node, fmt.Sprintf("racer%d", i))
		})
	}
	close(start)
	wg.Wait()
	created := 0
	for _, err := range errs {
		if err == nil {
			created++
		}
	}
	if got := heldUsers(t, ctx, node); created != 1 || got != held+1 {
		t.Fatalf("created %d, accounts %d, want 1 and %d (%v)", created, got, held+1, errs)
	}
}

func TestIdentityQuota_ExistingUsersAndRolesCount(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{})
	if _, err := createAccount(ctx, node, "one"); err != nil {
		t.Fatalf("create user: %v", err)
	}
	if _, err := createCustomRole(ctx, node, "one"); err != nil {
		t.Fatalf("create role: %v", err)
	}
	setLimits(t, node, &quota.Quotas{MaxUsers: new(int64(heldUsers(t, ctx, node))), MaxRoles: new(int64(1))})
	setUsage(t, node, quota.ResourceUsers, 0)
	setUsage(t, node, quota.ResourceRoles, 0)
	_, err := createAccount(ctx, node, "two")
	wantExceeded(t, err, quota.ResourceUsers)
	_, err = createCustomRole(ctx, node, "two")
	wantExceeded(t, err, quota.ResourceRoles)
}

func TestRoleQuota_CreatePastTheLimitIsRefusedUntilADelete(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxRoles: new(int64(1))})
	one, err := createCustomRole(ctx, node, "one")
	if err != nil {
		t.Fatalf("create one: %v", err)
	}
	_, err = createCustomRole(ctx, node, "two")
	wantExceeded(t, err, quota.ResourceRoles)
	if _, err := node.Role.GetRoleByName(ctx, "acme", "two"); err == nil {
		t.Fatal("the refused role exists")
	}
	wantUsage(t, node, quota.ResourceRoles, 1)
	if err := node.Role.DeleteRole(ctx, one.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	_ = node.Role.DeleteRole(ctx, one.ID)
	wantUsage(t, node, quota.ResourceRoles, 0)
	if _, err := createCustomRole(ctx, node, "two"); err != nil {
		t.Fatalf("create after the delete: %v", err)
	}
}

// The built-in roles are seeded at the limit, and take no slot.
func TestRoleQuota_BuiltInRolesAreNotMetered(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxRoles: new(int64(1))})
	if _, err := createCustomRole(ctx, node, "one"); err != nil {
		t.Fatalf("create: %v", err)
	}
	var exists *role.RoleNameExistsError
	for _, r := range role.BuiltInRoles("acme") {
		_, err := node.Role.CreateRole(ctx, &role.CreateRoleRequest{
			ID: r.ID, Name: r.Name, TenantID: "acme", Permissions: r.Permissions,
		})
		if err != nil && !errors.As(err, &exists) {
			t.Fatalf("seed %s at the limit: %v", r.Name, err)
		}
	}
	wantUsage(t, node, quota.ResourceRoles, 1)
}
