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
	"crypto/fips140"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Mock user service
// ---------------------------------------------------------------------------

type mockUserService struct {
	createFn    func(ctx context.Context, req *user.CreateUserRequest) (*user.User, error)
	getFn       func(ctx context.Context, id uint64) (*user.User, error)
	getByName   func(ctx context.Context, tenantID, username string) (*user.User, error)
	getByEmail  func(ctx context.Context, tenantID, email string) (*user.User, error)
	updateFn    func(ctx context.Context, req *user.UpdateUserRequest) (*user.User, error)
	deleteFn    func(ctx context.Context, id uint64) error
	listFn      func(ctx context.Context, req *user.ListUsersRequest) (*user.ListUsersResponse, error)
	enableFn    func(ctx context.Context, id uint64) error
	disableFn   func(ctx context.Context, id uint64) error
	suspendFn   func(ctx context.Context, id uint64) error
	unsuspendFn func(ctx context.Context, id uint64) error
	// byThumbFn, addCertFn and removeCertFn back the certificate-binding
	// verbs the GUI's UserBinding exposes; nil gives the default user.
	byThumbFn    func(ctx context.Context, thumbprint string) (*user.User, error)
	addCertFn    func(ctx context.Context, id uint64, thumbprint string, notAfterUnix int64) (*user.User, error)
	removeCertFn func(ctx context.Context, id uint64, thumbprint string) (*user.User, error)
}

func (m *mockUserService) CreateUser(ctx context.Context, req *user.CreateUserRequest) (*user.User, error) {
	if m.createFn != nil {
		return m.createFn(ctx, req)
	}
	return &user.User{ID: 1001, Username: req.Username, TenantID: req.TenantID, Lifecycle: user.LifecycleActive, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
}

func (m *mockUserService) GetUser(ctx context.Context, id uint64) (*user.User, error) {
	if m.getFn != nil {
		return m.getFn(ctx, id)
	}
	return &user.User{ID: id, Username: "testuser", TenantID: "system", Lifecycle: user.LifecycleActive}, nil
}

func (m *mockUserService) GetUserByUsername(ctx context.Context, tenantID, username string) (*user.User, error) {
	if m.getByName != nil {
		return m.getByName(ctx, tenantID, username)
	}
	return &user.User{ID: 1001, Username: username, TenantID: tenantID, Lifecycle: user.LifecycleActive}, nil
}

func (m *mockUserService) GetUserByEmail(ctx context.Context, tenantID, email string) (*user.User, error) {
	normalized := user.NormalizeEmail(email)
	if m.getByEmail != nil {
		return m.getByEmail(ctx, tenantID, normalized)
	}
	return &user.User{ID: 1001, Username: normalized, Email: normalized, TenantID: tenantID, Lifecycle: user.LifecycleActive}, nil
}

func (m *mockUserService) UpdateUser(ctx context.Context, req *user.UpdateUserRequest) (*user.User, error) {
	if m.updateFn != nil {
		return m.updateFn(ctx, req)
	}
	return &user.User{ID: req.ID, Username: "updated", TenantID: "system", Lifecycle: user.LifecycleActive, UpdatedAt: time.Now()}, nil
}

func (m *mockUserService) DeleteUser(ctx context.Context, id uint64) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, id)
	}
	return nil
}

func (m *mockUserService) ListUsers(ctx context.Context, req *user.ListUsersRequest) (*user.ListUsersResponse, error) {
	if m.listFn != nil {
		return m.listFn(ctx, req)
	}
	return &user.ListUsersResponse{
		Users: []*user.User{
			{ID: 1001, Username: "alice", TenantID: "system", Lifecycle: user.LifecycleActive},
		},
		Total:   1,
		HasMore: false,
	}, nil
}

func (m *mockUserService) EnableUser(ctx context.Context, id uint64) error {
	if m.enableFn != nil {
		return m.enableFn(ctx, id)
	}
	return nil
}

func (m *mockUserService) DisableUser(ctx context.Context, id uint64) error {
	if m.disableFn != nil {
		return m.disableFn(ctx, id)
	}
	return nil
}

func (m *mockUserService) SuspendUser(ctx context.Context, id uint64) error {
	if m.suspendFn != nil {
		return m.suspendFn(ctx, id)
	}
	return nil
}

func (m *mockUserService) UnsuspendUser(ctx context.Context, id uint64) error {
	if m.unsuspendFn != nil {
		return m.unsuspendFn(ctx, id)
	}
	return nil
}

func (m *mockUserService) UserByCertThumbprint(ctx context.Context, thumbprint string) (*user.User, error) {
	if m.byThumbFn != nil {
		return m.byThumbFn(ctx, thumbprint)
	}
	return &user.User{ID: 1001, Username: "testuser", TenantID: "system", Lifecycle: user.LifecycleActive,
		CertBindings: []user.CertBinding{{Thumbprint: thumbprint}}}, nil
}

func (m *mockUserService) AddCertBinding(ctx context.Context, id uint64, thumbprint string, notAfterUnix int64) (*user.User, error) {
	if m.addCertFn != nil {
		return m.addCertFn(ctx, id, thumbprint, notAfterUnix)
	}
	b := user.CertBinding{Thumbprint: thumbprint}
	if notAfterUnix > 0 {
		b.NotAfter = time.Unix(notAfterUnix, 0).UTC()
	}
	return &user.User{ID: id, Username: "testuser", TenantID: "system", Lifecycle: user.LifecycleActive,
		CertBindings: []user.CertBinding{b}}, nil
}

func (m *mockUserService) RemoveCertBinding(ctx context.Context, id uint64, thumbprint string) (*user.User, error) {
	if m.removeCertFn != nil {
		return m.removeCertFn(ctx, id, thumbprint)
	}
	return &user.User{ID: id, Username: "testuser", TenantID: "system", Lifecycle: user.LifecycleActive}, nil
}

// ---------------------------------------------------------------------------
// Mock role service
// ---------------------------------------------------------------------------

type mockRoleService struct {
	createFn     func(ctx context.Context, req *role.CreateRoleRequest) (*role.Role, error)
	getFn        func(ctx context.Context, id string) (*role.Role, error)
	getByNameFn  func(ctx context.Context, tenantID, name string) (*role.Role, error)
	updateFn     func(ctx context.Context, req *role.UpdateRoleRequest) (*role.Role, error)
	deleteFn     func(ctx context.Context, id string) error
	listFn       func(ctx context.Context, req *role.ListRolesRequest) (*role.ListRolesResponse, error)
	resolvePerms func(ctx context.Context, roleIDs []string) ([]permission.Permission, error)
	reconcileFn  func(ctx context.Context, tenantID string) (*role.ReconcileReport, error)
}

func (m *mockRoleService) CreateRole(ctx context.Context, req *role.CreateRoleRequest) (*role.Role, error) {
	if m.createFn != nil {
		return m.createFn(ctx, req)
	}
	return &role.Role{ID: "role-001", Name: req.Name, TenantID: req.TenantID, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
}

func (m *mockRoleService) GetRole(ctx context.Context, id string) (*role.Role, error) {
	if m.getFn != nil {
		return m.getFn(ctx, id)
	}
	return &role.Role{ID: id, Name: "testrole", TenantID: "system"}, nil
}

func (m *mockRoleService) GetRoleByName(ctx context.Context, tenantID, name string) (*role.Role, error) {
	if m.getByNameFn != nil {
		return m.getByNameFn(ctx, tenantID, name)
	}
	return &role.Role{ID: "role-001", Name: name, TenantID: tenantID}, nil
}

func (m *mockRoleService) UpdateRole(ctx context.Context, req *role.UpdateRoleRequest) (*role.Role, error) {
	if m.updateFn != nil {
		return m.updateFn(ctx, req)
	}
	return &role.Role{ID: req.ID, Name: "updated", TenantID: "system", UpdatedAt: time.Now()}, nil
}

func (m *mockRoleService) DeleteRole(ctx context.Context, id string) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, id)
	}
	return nil
}

func (m *mockRoleService) ListRoles(ctx context.Context, req *role.ListRolesRequest) (*role.ListRolesResponse, error) {
	if m.listFn != nil {
		return m.listFn(ctx, req)
	}
	return &role.ListRolesResponse{
		Roles: []*role.Role{
			{ID: "role-001", Name: "admin", TenantID: "system"},
		},
		Total:   1,
		HasMore: false,
	}, nil
}

func (m *mockRoleService) ResolvePermissions(ctx context.Context, roleIDs []string) ([]permission.Permission, error) {
	if m.resolvePerms != nil {
		return m.resolvePerms(ctx, roleIDs)
	}
	return []permission.Permission{}, nil
}

// ---------------------------------------------------------------------------
// Mock cert provider
// ---------------------------------------------------------------------------

type mockCertProvider struct {
	issueFn   func(ctx context.Context, req *cert.IssueRequest) (*cert.IssuedCert, error)
	revokeFn  func(ctx context.Context, serial string) (*cert.RevokeResult, error)
	isRevoked func(ctx context.Context, serial string) (bool, error)
	listFn    func(ctx context.Context, tenantID string) ([]*cert.CertRecord, error)
	tenantFn  func(ctx context.Context, serial string) (string, bool, error)
	caCertFn  func() []byte
}

func (m *mockCertProvider) IssueClientCert(ctx context.Context, req *cert.IssueRequest) (*cert.IssuedCert, error) {
	if m.issueFn != nil {
		return m.issueFn(ctx, req)
	}
	return &cert.IssuedCert{
		CertPEM: []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"),
		Serial:  "AABBCCDD",
	}, nil
}

func (m *mockCertProvider) RevokeCert(ctx context.Context, serial string) (*cert.RevokeResult, error) {
	if m.revokeFn != nil {
		return m.revokeFn(ctx, serial)
	}
	return &cert.RevokeResult{Serial: serial, Outcome: cert.RevokeOutcomeRecordUpdated}, nil
}

func (m *mockCertProvider) IsRevoked(ctx context.Context, serial string) (bool, error) {
	if m.isRevoked != nil {
		return m.isRevoked(ctx, serial)
	}
	return false, nil
}

func (m *mockCertProvider) ListCerts(ctx context.Context, tenantID string) ([]*cert.CertRecord, error) {
	if m.listFn != nil {
		return m.listFn(ctx, tenantID)
	}
	return []*cert.CertRecord{
		{Serial: "AABBCCDD", Username: "testuser", TenantID: tenantID, IssuedAt: time.Now(), ExpiresAt: time.Now().Add(24 * time.Hour)},
	}, nil
}

func (m *mockCertProvider) CACertPEM() []byte {
	if m.caCertFn != nil {
		return m.caCertFn()
	}
	return []byte("-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n")
}

// ---------------------------------------------------------------------------
// Auth connection binding helper
// ---------------------------------------------------------------------------

func newAuthTestConnectionBinding(
	t *testing.T,
	userSvc user.UserServicer,
	roleSvc role.RoleServicer,
	certProv cert.CertProvider,
) *ConnectionBinding {
	t.Helper()
	var opts []embedded.Option
	if userSvc != nil {
		opts = append(opts, embedded.WithUserService(userSvc))
	}
	if roleSvc != nil {
		opts = append(opts, embedded.WithRoleService(roleSvc))
	}
	if certProv != nil {
		opts = append(opts, embedded.WithCertProvider(certProv))
	}
	trans, err := embedded.New(newMockKVService(), newMockAdminService(), opts...)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(trans)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	conn := NewConnectionBinding(testLogger(t))
	conn.SetClient(cl)
	return conn
}

// ---------------------------------------------------------------------------
// UserBinding - connected success path tests
// ---------------------------------------------------------------------------

func TestUserBinding_Create_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	u, err := b.Create(&transport.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "alice",
		TenantID: "system",
	})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if u == nil {
		t.Fatal("expected non-nil user")
	}
}

func TestUserBinding_Create_ServiceError(t *testing.T) {
	svc := &mockUserService{
		createFn: func(_ context.Context, _ *user.CreateUserRequest) (*user.User, error) {
			return nil, errors.New("create failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	_, err := b.Create(&transport.CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice"})
	if err == nil {
		t.Fatal("expected error from Create")
	}
}

func TestUserBinding_Get_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	u, err := b.Get("1001")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if u == nil {
		t.Fatal("expected non-nil user")
	}
}

func TestUserBinding_Get_ServiceError(t *testing.T) {
	svc := &mockUserService{
		getFn: func(_ context.Context, _ uint64) (*user.User, error) {
			return nil, errors.New("not found")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	_, err := b.Get("9999")
	if err == nil {
		t.Fatal("expected error from Get")
	}
}

func TestUserBinding_Update_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	u, err := b.Update(&transport.UpdateUserRequest{ID: 1001})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if u == nil {
		t.Fatal("expected non-nil user")
	}
}

func TestUserBinding_Update_ServiceError(t *testing.T) {
	svc := &mockUserService{
		updateFn: func(_ context.Context, _ *user.UpdateUserRequest) (*user.User, error) {
			return nil, errors.New("update failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	_, err := b.Update(&transport.UpdateUserRequest{ID: 1001})
	if err == nil {
		t.Fatal("expected error from Update")
	}
}

func TestUserBinding_Delete_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Delete("1001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestUserBinding_Delete_ServiceError(t *testing.T) {
	svc := &mockUserService{
		deleteFn: func(_ context.Context, _ uint64) error {
			return errors.New("delete failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Delete("1001"); err == nil {
		t.Fatal("expected error from Delete")
	}
}

func TestUserBinding_List_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	resp, err := b.List(&transport.ListUsersRequest{TenantID: "system"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestUserBinding_List_ServiceError(t *testing.T) {
	svc := &mockUserService{
		listFn: func(_ context.Context, _ *user.ListUsersRequest) (*user.ListUsersResponse, error) {
			return nil, errors.New("list failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	_, err := b.List(&transport.ListUsersRequest{TenantID: "system"})
	if err == nil {
		t.Fatal("expected error from List")
	}
}

func TestUserBinding_Enable_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Enable("1001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestUserBinding_Enable_ServiceError(t *testing.T) {
	svc := &mockUserService{
		enableFn: func(_ context.Context, _ uint64) error {
			return errors.New("enable failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Enable("1001"); err == nil {
		t.Fatal("expected error from Enable")
	}
}

func TestUserBinding_Disable_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Disable("1001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestUserBinding_Disable_ServiceError(t *testing.T) {
	svc := &mockUserService{
		disableFn: func(_ context.Context, _ uint64) error {
			return errors.New("disable failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Disable("1001"); err == nil {
		t.Fatal("expected error from Disable")
	}
}

func TestUserBinding_Suspend_Success(t *testing.T) {
	var got uint64
	svc := &mockUserService{
		suspendFn: func(_ context.Context, id uint64) error {
			got = id
			return nil
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Suspend("1001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if got != 1001 {
		t.Fatalf("SuspendUser got id %d, want 1001", got)
	}
}

func TestUserBinding_Suspend_ServiceError(t *testing.T) {
	svc := &mockUserService{
		suspendFn: func(_ context.Context, _ uint64) error {
			return errors.New("suspend failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Suspend("1001"); err == nil {
		t.Fatal("expected error from Suspend")
	}
}

func TestUserBinding_Suspend_InvalidID(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	var ide *InvalidUserIDError
	if err := b.Suspend("not-a-number"); !errors.As(err, &ide) {
		t.Fatalf("expected InvalidUserIDError, got: %T: %v", err, err)
	}
}

func TestUserBinding_Unsuspend_Success(t *testing.T) {
	var got uint64
	svc := &mockUserService{
		unsuspendFn: func(_ context.Context, id uint64) error {
			got = id
			return nil
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Unsuspend("1001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if got != 1001 {
		t.Fatalf("UnsuspendUser got id %d, want 1001", got)
	}
}

func TestUserBinding_Unsuspend_ServiceError(t *testing.T) {
	svc := &mockUserService{
		unsuspendFn: func(_ context.Context, _ uint64) error {
			return errors.New("unsuspend failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, svc, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	if err := b.Unsuspend("1001"); err == nil {
		t.Fatal("expected error from Unsuspend")
	}
}

func TestUserBinding_Unsuspend_InvalidID(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, nil, nil)
	b := NewUserBinding(testLogger(t), conn)

	var ide *InvalidUserIDError
	if err := b.Unsuspend("not-a-number"); !errors.As(err, &ide) {
		t.Fatalf("expected InvalidUserIDError, got: %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// RoleBinding - connected success path tests
// ---------------------------------------------------------------------------

func TestRoleBinding_Create_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	r, err := b.Create(&transport.CreateRoleRequest{Name: "editor", TenantID: "system"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if r == nil {
		t.Fatal("expected non-nil role")
	}
}

func TestRoleBinding_Create_ServiceError(t *testing.T) {
	svc := &mockRoleService{
		createFn: func(_ context.Context, _ *role.CreateRoleRequest) (*role.Role, error) {
			return nil, errors.New("create failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	_, err := b.Create(&transport.CreateRoleRequest{Name: "editor"})
	if err == nil {
		t.Fatal("expected error from Create")
	}
}

func TestRoleBinding_Get_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	r, err := b.Get("role-001")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if r == nil {
		t.Fatal("expected non-nil role")
	}
}

func TestRoleBinding_Get_ServiceError(t *testing.T) {
	svc := &mockRoleService{
		getFn: func(_ context.Context, _ string) (*role.Role, error) {
			return nil, errors.New("not found")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	_, err := b.Get("role-missing")
	if err == nil {
		t.Fatal("expected error from Get")
	}
}

func TestRoleBinding_Update_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	r, err := b.Update(&transport.UpdateRoleRequest{ID: "role-001"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if r == nil {
		t.Fatal("expected non-nil role")
	}
}

func TestRoleBinding_Update_ServiceError(t *testing.T) {
	svc := &mockRoleService{
		updateFn: func(_ context.Context, _ *role.UpdateRoleRequest) (*role.Role, error) {
			return nil, errors.New("update failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	_, err := b.Update(&transport.UpdateRoleRequest{ID: "role-001"})
	if err == nil {
		t.Fatal("expected error from Update")
	}
}

func TestRoleBinding_Delete_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	if err := b.Delete("role-001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestRoleBinding_Delete_ServiceError(t *testing.T) {
	svc := &mockRoleService{
		deleteFn: func(_ context.Context, _ string) error {
			return errors.New("delete failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	if err := b.Delete("role-001"); err == nil {
		t.Fatal("expected error from Delete")
	}
}

func TestRoleBinding_List_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	resp, err := b.List(&transport.ListRolesRequest{TenantID: "system"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestRoleBinding_List_ServiceError(t *testing.T) {
	svc := &mockRoleService{
		listFn: func(_ context.Context, _ *role.ListRolesRequest) (*role.ListRolesResponse, error) {
			return nil, errors.New("list failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	_, err := b.List(&transport.ListRolesRequest{TenantID: "system"})
	if err == nil {
		t.Fatal("expected error from List")
	}
}

func TestRoleBinding_Assign_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	if err := b.Assign("1001", "role-001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestRoleBinding_Assign_ServiceError(t *testing.T) {
	roleSvc := &mockRoleService{
		getFn: func(_ context.Context, _ string) (*role.Role, error) {
			return nil, errors.New("role not found")
		},
	}
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, roleSvc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	if err := b.Assign("1001", "role-missing"); err == nil {
		t.Fatal("expected error from Assign")
	}
}

func TestRoleBinding_Unassign_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, &mockUserService{}, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	if err := b.Unassign("1001", "role-001"); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestRoleBinding_Unassign_ServiceError(t *testing.T) {
	userSvc := &mockUserService{
		getFn: func(_ context.Context, _ uint64) (*user.User, error) {
			return nil, errors.New("user not found")
		},
	}
	conn := newAuthTestConnectionBinding(t, userSvc, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	if err := b.Unassign("user-missing", "role-001"); err == nil {
		t.Fatal("expected error from Unassign")
	}
}

func TestRoleBinding_ListPermissions_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, &mockRoleService{}, nil)
	b := NewRoleBinding(testLogger(t), conn)

	resp, err := b.ListPermissions()
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

// TestRoleBinding_Reconcile_Success drives the binding through the embedded
// transport to the role service and checks the report survives the trip.
func TestRoleBinding_Reconcile_Success(t *testing.T) {
	var gotTenant string
	svc := &mockRoleService{
		reconcileFn: func(_ context.Context, tenantID string) (*role.ReconcileReport, error) {
			gotTenant = tenantID
			return &role.ReconcileReport{
				TenantID: tenantID,
				Roles: []role.RoleReconcileResult{
					{RoleID: "role-admin", Name: "admin", Added: []permission.Permission{"certs:issue"}, Removed: []permission.Permission{"certs:generate"}},
					{RoleID: "role-auditor", Name: "auditor", Created: true, Added: []permission.Permission{"audit:read"}},
				},
			}, nil
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	resp, err := b.Reconcile(&transport.ReconcileRolesRequest{TenantID: "system"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if gotTenant != "system" {
		t.Fatalf("service saw tenant %q, want system", gotTenant)
	}
	if resp.TenantID != "system" || len(resp.Roles) != 2 {
		t.Fatalf("unexpected report: %+v", resp)
	}
	if r := resp.Roles[0]; r.RoleID != "role-admin" || r.Created || len(r.Added) != 1 || r.Removed[0] != "certs:generate" {
		t.Fatalf("unexpected updated role: %+v", r)
	}
	if r := resp.Roles[1]; !r.Created || r.Added[0] != "audit:read" {
		t.Fatalf("unexpected created role: %+v", r)
	}
}

func TestRoleBinding_Reconcile_ServiceError(t *testing.T) {
	svc := &mockRoleService{
		reconcileFn: func(_ context.Context, _ string) (*role.ReconcileReport, error) {
			return nil, errors.New("reconcile failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, svc, nil)
	b := NewRoleBinding(testLogger(t), conn)

	_, err := b.Reconcile(&transport.ReconcileRolesRequest{TenantID: "system"})
	if err == nil || !strings.Contains(err.Error(), "reconcile failed") {
		t.Fatalf("expected the service error from Reconcile, got: %v", err)
	}
}

// newReconcileAllConnectionBinding connects a binding to a client whose
// all-tenant reconcile answers resp/rerr (roles_reconcile_all_cmd_test.go).
func newReconcileAllConnectionBinding(t *testing.T, resp *transport.ReconcileAllTenantsRolesResponse, rerr error) *ConnectionBinding {
	t.Helper()
	base, err := newMockAuthTransport()
	if err != nil {
		t.Fatalf("newMockAuthTransport: %v", err)
	}
	cl, err := sdk.NewClient(&reconcileAllTransport{mockAuthTransport: base, resp: resp, err: rerr})
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	conn := NewConnectionBinding(testLogger(t))
	conn.SetClient(cl)
	return conn
}

func TestRoleBinding_ReconcileAllTenants_Success(t *testing.T) {
	conn := newReconcileAllConnectionBinding(t, reconcileAllReport(true), nil)
	b := NewRoleBinding(testLogger(t), conn)

	resp, err := b.ReconcileAllTenants()
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if len(resp.Tenants) != 2 || resp.Tenants[1].TenantID != "acme" {
		t.Fatalf("unexpected tenants: %+v", resp.Tenants)
	}
	if len(resp.Skipped) != 1 || resp.Skipped[0].Reason != "sealed" {
		t.Fatalf("unexpected skipped: %+v", resp.Skipped)
	}
	if len(resp.Failed) != 1 || resp.Failed[0].TenantID != "broken" {
		t.Fatalf("unexpected failed: %+v", resp.Failed)
	}
}

func TestRoleBinding_ReconcileAllTenants_ServiceError(t *testing.T) {
	conn := newReconcileAllConnectionBinding(t, nil, errors.New("permission denied: roles:reconcile_all"))
	b := NewRoleBinding(testLogger(t), conn)

	_, err := b.ReconcileAllTenants()
	if err == nil || !strings.Contains(err.Error(), "roles:reconcile_all") {
		t.Fatalf("expected the refusal from ReconcileAllTenants, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// CertBinding - connected success path tests
// ---------------------------------------------------------------------------

// TestCertBinding_Issue_Success proves that with no CSR in the input, the
// binding generates a fresh key on this machine (never sent to the server)
// and returns it beside the issued certificate.
func TestCertBinding_Issue_Success(t *testing.T) {
	conn := newAuthTestConnectionBindingWithCertEnroll(t, &fakeCertEnrollment{})
	b := NewCertBinding(testLogger(t), conn)

	out, err := b.Issue(&IssueCertInput{Username: "alice"})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if out == nil {
		t.Fatal("expected non-nil output")
	}
	if out.KeyPEM == "" {
		t.Fatal("expected a locally generated key when the input carried no CSR")
	}
	if out.Serial == "" {
		t.Fatal("expected a non-empty serial")
	}
}

// TestCertBinding_Issue_WithCSR_Success proves that with a CSR already in
// the input, the binding generates no key of its own.
func TestCertBinding_Issue_WithCSR_Success(t *testing.T) {
	_, csrPEM, err := newClientKeyAndCSR("alice")
	if err != nil {
		t.Fatalf("newClientKeyAndCSR: %v", err)
	}
	conn := newAuthTestConnectionBindingWithCertEnroll(t, &fakeCertEnrollment{})
	b := NewCertBinding(testLogger(t), conn)

	out, err := b.Issue(&IssueCertInput{Username: "alice", CSRPEM: string(csrPEM)})
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if out.KeyPEM != "" {
		t.Fatal("expected no locally generated key when the input carried a CSR")
	}
}

func TestCertBinding_Issue_ServiceError(t *testing.T) {
	fe := &fakeCertEnrollment{
		signFn: func(_ context.Context, _ *service.SignCertificateRequest) (*service.EnrolledCertificate, error) {
			return nil, errors.New("ca key not loaded")
		},
	}
	conn := newAuthTestConnectionBindingWithCertEnroll(t, fe)
	b := NewCertBinding(testLogger(t), conn)

	_, err := b.Issue(&IssueCertInput{Username: "alice"})
	if err == nil {
		t.Fatal("expected error from Issue")
	}
}

// TestCertBinding_Export_Success exercises the LOCAL build path: Export
// never calls the connected server (go-qrdb security review -- no private
// key may reach a node), so it needs no connection at all, and the cert/key
// must be a real, matching pair for cert.EncodePKCS12 to accept.
func TestCertBinding_Export_Success(t *testing.T) {
	b := NewCertBinding(testLogger(t), nil)
	certPEM, keyPEM := generateSelfSignedCertAndKeyPEM(t)

	resp, err := b.Export(&ExportCertInput{
		CertPEM:    string(certPEM),
		KeyPEM:     string(keyPEM),
		Passphrase: "secret",
	})
	if fips140.Enforced() {
		// PKCS#12 export is refused outright under strict FIPS
		// enforcement; see the exemption register in
		// docs/seal/fips140-mode.md.
		var unavailable *cert.PKCS12FIPSUnavailableError
		if !errors.As(err, &unavailable) {
			t.Fatalf("expected *cert.PKCS12FIPSUnavailableError, got %T: %v", err, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if resp == nil || resp.PKCS12 == "" {
		t.Fatal("expected a non-empty PKCS12 response")
	}
}

func TestCertBinding_Export_EncodingError(t *testing.T) {
	b := NewCertBinding(testLogger(t), nil)

	_, err := b.Export(&ExportCertInput{CertPEM: "x", KeyPEM: "y"})
	if err == nil {
		t.Fatal("expected error from Export over invalid PEM")
	}
}

func TestCertBinding_Revoke_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, nil, &mockCertProvider{})
	b := NewCertBinding(testLogger(t), conn)

	result, err := b.Revoke("AABBCCDD")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !result.RecordFound {
		t.Error("expected RecordFound true")
	}
}

func TestCertBinding_Revoke_DenyBySerial(t *testing.T) {
	prov := &mockCertProvider{
		revokeFn: func(_ context.Context, serial string) (*cert.RevokeResult, error) {
			return &cert.RevokeResult{Serial: serial, Outcome: cert.RevokeOutcomeDenyBySerial}, nil
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, nil, prov)
	b := NewCertBinding(testLogger(t), conn)

	result, err := b.Revoke("peer-issued")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result.RecordFound {
		t.Error("expected RecordFound false for a deny-by-serial revocation")
	}
}

func TestCertBinding_Revoke_ServiceError(t *testing.T) {
	prov := &mockCertProvider{
		revokeFn: func(_ context.Context, _ string) (*cert.RevokeResult, error) {
			return nil, errors.New("revoke failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, nil, prov)
	b := NewCertBinding(testLogger(t), conn)

	if _, err := b.Revoke("AABBCCDD"); err == nil {
		t.Fatal("expected error from Revoke")
	}
}

func TestCertBinding_List_Success(t *testing.T) {
	conn := newAuthTestConnectionBinding(t, nil, nil, &mockCertProvider{})
	b := NewCertBinding(testLogger(t), conn)

	resp, err := b.List("system")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestCertBinding_List_ServiceError(t *testing.T) {
	prov := &mockCertProvider{
		listFn: func(_ context.Context, _ string) ([]*cert.CertRecord, error) {
			return nil, errors.New("list failed")
		},
	}
	conn := newAuthTestConnectionBinding(t, nil, nil, prov)
	b := NewCertBinding(testLogger(t), conn)

	_, err := b.List("system")
	if err == nil {
		t.Fatal("expected error from List")
	}
}

// ReconcileBuiltInRoles satisfies role.RoleServicer; this double never
// drifts unless reconcileFn says otherwise.
func (m *mockRoleService) ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*role.ReconcileReport, error) {
	if m.reconcileFn != nil {
		return m.reconcileFn(ctx, tenantID)
	}
	return &role.ReconcileReport{TenantID: tenantID}, nil
}

// TenantForSerial resolves the owning tenant for a serial. The default is
// ("", false, nil) -- the deny-by-serial case -- because a double holding no
// records genuinely owns no serials, and a double that claimed otherwise would
// let a cross-tenant revocation pass a test written to catch one.
func (m *mockCertProvider) TenantForSerial(ctx context.Context, serial string) (string, bool, error) {
	if m.tenantFn != nil {
		return m.tenantFn(ctx, serial)
	}
	return "", false, nil
}
