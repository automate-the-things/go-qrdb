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

package main

import (
	"bytes"
	"context"
	"crypto/fips140"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Mock auth transport
// ---------------------------------------------------------------------------

// mockAuthTransport wraps the embedded transport and overrides the User,
// Role, and Cert client methods with in-memory mock implementations.
type mockAuthTransport struct {
	*embedded.Transport
	users mockUserClient
	roles mockRoleClient
	certs mockCertClient
}

// newMockAuthTransport creates a mock transport with functional User,
// Role, and Cert clients backed by in-memory mock state.
func newMockAuthTransport() (*mockAuthTransport, error) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	base, err := embedded.New(kvSvc, adminSvc)
	if err != nil {
		return nil, err
	}
	return &mockAuthTransport{
		Transport: base,
		users:     newMockUserClient(),
		roles:     newMockRoleClient(),
		certs:     newMockCertClient(),
	}, nil
}

// User client delegation.
func (m *mockAuthTransport) CreateUser(ctx context.Context, req *transport.CreateUserRequest) (*transport.User, error) {
	return m.users.CreateUser(ctx, req)
}
func (m *mockAuthTransport) GetUser(ctx context.Context, id uint64) (*transport.User, error) {
	return m.users.GetUser(ctx, id)
}
func (m *mockAuthTransport) AddCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*transport.User, error) {
	return m.users.AddCertBinding(ctx, userID, thumbprint, notAfterUnix)
}
func (m *mockAuthTransport) RemoveCertBinding(ctx context.Context, userID uint64, thumbprint string) (*transport.User, error) {
	return m.users.RemoveCertBinding(ctx, userID, thumbprint)
}
func (m *mockAuthTransport) UpdateUser(ctx context.Context, req *transport.UpdateUserRequest) (*transport.User, error) {
	return m.users.UpdateUser(ctx, req)
}
func (m *mockAuthTransport) DeleteUser(ctx context.Context, id uint64) error {
	return m.users.DeleteUser(ctx, id)
}
func (m *mockAuthTransport) ListUsers(ctx context.Context, req *transport.ListUsersRequest) (*transport.ListUsersResponse, error) {
	return m.users.ListUsers(ctx, req)
}
func (m *mockAuthTransport) EnableUser(ctx context.Context, id uint64) error {
	return m.users.EnableUser(ctx, id)
}
func (m *mockAuthTransport) DisableUser(ctx context.Context, id uint64) error {
	return m.users.DisableUser(ctx, id)
}
func (m *mockAuthTransport) SuspendUser(ctx context.Context, id uint64) error {
	return m.users.SuspendUser(ctx, id)
}
func (m *mockAuthTransport) UnsuspendUser(ctx context.Context, id uint64) error {
	return m.users.UnsuspendUser(ctx, id)
}

// Role client delegation.
func (m *mockAuthTransport) CreateRole(ctx context.Context, req *transport.CreateRoleRequest) (*transport.Role, error) {
	return m.roles.CreateRole(ctx, req)
}
func (m *mockAuthTransport) GetRole(ctx context.Context, id string) (*transport.Role, error) {
	return m.roles.GetRole(ctx, id)
}
func (m *mockAuthTransport) GetRoleByName(ctx context.Context, req *transport.GetRoleByNameRequest) (*transport.Role, error) {
	return m.roles.GetRoleByName(ctx, req)
}
func (m *mockAuthTransport) UpdateRole(ctx context.Context, req *transport.UpdateRoleRequest) (*transport.Role, error) {
	return m.roles.UpdateRole(ctx, req)
}
func (m *mockAuthTransport) DeleteRole(ctx context.Context, id string) error {
	return m.roles.DeleteRole(ctx, id)
}
func (m *mockAuthTransport) ListRoles(ctx context.Context, req *transport.ListRolesRequest) (*transport.ListRolesResponse, error) {
	return m.roles.ListRoles(ctx, req)
}
func (m *mockAuthTransport) AssignRole(ctx context.Context, userID uint64, roleID string) error {
	return m.roles.AssignRole(ctx, userID, roleID)
}
func (m *mockAuthTransport) UnassignRole(ctx context.Context, userID uint64, roleID string) error {
	return m.roles.UnassignRole(ctx, userID, roleID)
}
func (m *mockAuthTransport) ListPermissions(ctx context.Context) (*transport.ListPermissionsResponse, error) {
	return m.roles.ListPermissions(ctx)
}
func (m *mockAuthTransport) ResolvePermissions(ctx context.Context, req *transport.ResolvePermissionsRequest) (*transport.ResolvePermissionsResponse, error) {
	return m.roles.ResolvePermissions(ctx, req)
}

func (m *mockAuthTransport) ReconcileBuiltInRoles(ctx context.Context, req *transport.ReconcileRolesRequest) (*transport.ReconcileRolesResponse, error) {
	return m.roles.ReconcileBuiltInRoles(ctx, req)
}

// Cert client delegation.
func (m *mockAuthTransport) IssueCert(ctx context.Context, req *transport.IssueCertRequest) (*transport.EnrolledCert, error) {
	return m.certs.IssueCert(ctx, req)
}
func (m *mockAuthTransport) EnrollCert(ctx context.Context, req *transport.EnrollCertRequest) (*transport.EnrolledCert, error) {
	return m.certs.EnrollCert(ctx, req)
}
func (m *mockAuthTransport) RevokeCert(ctx context.Context, serial string) (*transport.RevokeResult, error) {
	return m.certs.RevokeCert(ctx, serial)
}
func (m *mockAuthTransport) ListCerts(ctx context.Context, tenantID string) (*transport.ListCertsResponse, error) {
	return m.certs.ListCerts(ctx, tenantID)
}

// ---------------------------------------------------------------------------
// Mock user client
// ---------------------------------------------------------------------------

// mockUserClient implements transport.UserClient with in-memory state.
type mockUserClient struct {
	users    map[uint64]*transport.User
	nextID   uint64
	disabled map[uint64]bool
}

func newMockUserClient() mockUserClient {
	users := map[uint64]*transport.User{
		1: {
			ID:        1,
			Username:  "alice",
			TenantID:  "tenant-1",
			RoleIDs:   []string{"role-admin"},
			Lifecycle: "active",
			System:    false,
			CreatedAt: "2026-01-01T00:00:00Z",
			UpdatedAt: "2026-01-01T00:00:00Z",
		},
		2: {
			ID:        2,
			Username:  "bob",
			TenantID:  "tenant-1",
			RoleIDs:   []string{"role-reader"},
			Lifecycle: "active",
			System:    false,
			CreatedAt: "2026-01-02T00:00:00Z",
			UpdatedAt: "2026-01-02T00:00:00Z",
		},
	}
	return mockUserClient{
		users:    users,
		nextID:   3,
		disabled: make(map[uint64]bool),
	}
}

func (m *mockUserClient) CreateUser(_ context.Context, req *transport.CreateUserRequest) (*transport.User, error) {
	id := m.nextID
	m.nextID++
	// Echo the identity fields. A double that drops them cannot show whether
	// the CLI forwarded --email/--name at all.
	u := &transport.User{
		ID:        id,
		Username:  req.Username,
		Email:     req.Email,
		Name:      req.Name,
		TenantID:  req.TenantID,
		RoleIDs:   req.RoleIDs,
		Lifecycle: "active",
		System:    false,
		CreatedAt: "2026-02-26T00:00:00Z",
		UpdatedAt: "2026-02-26T00:00:00Z",
	}
	m.users[id] = u
	return u, nil
}

func (m *mockUserClient) GetUser(_ context.Context, id uint64) (*transport.User, error) {
	u, ok := m.users[id]
	if !ok {
		return nil, &transport.UserNotFoundError{ID: id}
	}
	return u, nil
}

// AddCertBinding enrols a canonical SPKI binding, idempotently for an
// identical thumbprint, as the server does.
func (m *mockUserClient) AddCertBinding(_ context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*transport.User, error) {
	u, ok := m.users[userID]
	if !ok {
		return nil, &transport.UserNotFoundError{ID: userID}
	}
	for _, b := range u.CertBindings {
		if b.Thumbprint == thumbprint {
			return u, nil
		}
	}
	b := transport.CertBinding{Thumbprint: thumbprint, Kind: "spki"}
	if notAfterUnix > 0 {
		b.NotAfter = time.Unix(notAfterUnix, 0).UTC().Format(time.RFC3339)
	}
	u.CertBindings = append(u.CertBindings, b)
	return u, nil
}

// RemoveCertBinding withdraws one binding and, as the server does, refuses a
// thumbprint the user does not hold.
func (m *mockUserClient) RemoveCertBinding(_ context.Context, userID uint64, thumbprint string) (*transport.User, error) {
	u, ok := m.users[userID]
	if !ok {
		return nil, &transport.UserNotFoundError{ID: userID}
	}
	for i, b := range u.CertBindings {
		if b.Thumbprint == thumbprint {
			u.CertBindings = append(u.CertBindings[:i], u.CertBindings[i+1:]...)
			return u, nil
		}
	}
	return nil, &user.CertBindingNotFoundError{UserID: userID, Thumbprint: thumbprint}
}

func (m *mockUserClient) UpdateUser(_ context.Context, req *transport.UpdateUserRequest) (*transport.User, error) {
	u, ok := m.users[req.ID]
	if !ok {
		return nil, &transport.UserNotFoundError{ID: req.ID}
	}
	if req.Username != "" {
		u.Username = req.Username
	}
	if req.Email != "" {
		u.Email = req.Email
	}
	if req.Name != "" {
		u.Name = req.Name
	}
	if len(req.RoleIDs) > 0 {
		u.RoleIDs = req.RoleIDs
	}
	if req.RoleBindings != nil {
		u.RoleBindings = req.RoleBindings
	}
	if req.Attributes != nil {
		u.Attributes = req.Attributes
	}
	u.UpdatedAt = "2026-02-26T12:00:00Z"
	return u, nil
}

func (m *mockUserClient) DeleteUser(_ context.Context, id uint64) error {
	if _, ok := m.users[id]; !ok {
		return &transport.UserNotFoundError{ID: id}
	}
	delete(m.users, id)
	return nil
}

func (m *mockUserClient) ListUsers(_ context.Context, _ *transport.ListUsersRequest) (*transport.ListUsersResponse, error) {
	var users []*transport.User
	for _, u := range m.users {
		users = append(users, u)
	}
	return &transport.ListUsersResponse{
		Users:   users,
		Total:   len(users),
		HasMore: false,
	}, nil
}

func (m *mockUserClient) EnableUser(_ context.Context, id uint64) error {
	u, ok := m.users[id]
	if !ok {
		return &transport.UserNotFoundError{ID: id}
	}
	u.Lifecycle = "active"
	delete(m.disabled, id)
	return nil
}

func (m *mockUserClient) DisableUser(_ context.Context, id uint64) error {
	u, ok := m.users[id]
	if !ok {
		return &transport.UserNotFoundError{ID: id}
	}
	u.Lifecycle = "disabled"
	m.disabled[id] = true
	return nil
}

// SuspendUser follows the store's rule: active becomes suspended, an already
// suspended user succeeds unchanged, and any other state is refused.
func (m *mockUserClient) SuspendUser(_ context.Context, id uint64) error {
	return m.suspension(id, user.LifecycleActive, user.LifecycleSuspended)
}

// UnsuspendUser is SuspendUser's inverse under the same rule: it brings back
// only a suspended user, never a disabled or locked one.
func (m *mockUserClient) UnsuspendUser(_ context.Context, id uint64) error {
	return m.suspension(id, user.LifecycleSuspended, user.LifecycleActive)
}

func (m *mockUserClient) suspension(id uint64, from, to user.Lifecycle) error {
	u, ok := m.users[id]
	if !ok {
		return &transport.UserNotFoundError{ID: id}
	}
	switch user.Lifecycle(u.Lifecycle) {
	case to:
		return nil
	case from:
		u.Lifecycle = string(to)
		return nil
	default:
		return &user.LifecycleTransitionError{ID: id, From: user.Lifecycle(u.Lifecycle), To: to}
	}
}

// ---------------------------------------------------------------------------
// Mock role client
// ---------------------------------------------------------------------------

// mockRoleClient implements transport.RoleClient with in-memory state.
type mockRoleClient struct {
	roles  map[string]*transport.Role
	nextID int
}

func newMockRoleClient() mockRoleClient {
	roles := map[string]*transport.Role{
		"role-admin": {
			ID:          "role-admin",
			Name:        "admin",
			TenantID:    "tenant-1",
			Permissions: []string{"kv:read", "kv:write", "admin:manage"},
			System:      true,
			CreatedAt:   "2026-01-01T00:00:00Z",
			UpdatedAt:   "2026-01-01T00:00:00Z",
		},
		"role-reader": {
			ID:          "role-reader",
			Name:        "reader",
			TenantID:    "tenant-1",
			Permissions: []string{"kv:read"},
			System:      false,
			CreatedAt:   "2026-01-02T00:00:00Z",
			UpdatedAt:   "2026-01-02T00:00:00Z",
		},
	}
	return mockRoleClient{roles: roles, nextID: 3}
}

func (m *mockRoleClient) CreateRole(_ context.Context, req *transport.CreateRoleRequest) (*transport.Role, error) {
	id := "role-" + strings.Repeat("0", m.nextID)
	m.nextID++
	r := &transport.Role{
		ID:          id,
		Name:        req.Name,
		TenantID:    req.TenantID,
		Permissions: req.Permissions,
		System:      false,
		CreatedAt:   "2026-02-26T00:00:00Z",
		UpdatedAt:   "2026-02-26T00:00:00Z",
	}
	m.roles[id] = r
	return r, nil
}

func (m *mockRoleClient) GetRole(_ context.Context, id string) (*transport.Role, error) {
	r, ok := m.roles[id]
	if !ok {
		return nil, &transport.RoleNotFoundError{ID: id}
	}
	return r, nil
}

func (m *mockRoleClient) GetRoleByName(_ context.Context, req *transport.GetRoleByNameRequest) (*transport.Role, error) {
	for _, r := range m.roles {
		if r.Name == req.Name {
			return r, nil
		}
	}
	return nil, &transport.RoleNotFoundError{ID: req.Name}
}

// ReconcileBuiltInRoles reports a fixed repair: one built-in that gained a
// verb and lost a retired one, and one that was seeded — the go-qrdb#354 shape.
func (m *mockRoleClient) ReconcileBuiltInRoles(_ context.Context, req *transport.ReconcileRolesRequest) (*transport.ReconcileRolesResponse, error) {
	tenantID := ""
	if req != nil {
		tenantID = req.TenantID
	}
	if tenantID == "converged" {
		return &transport.ReconcileRolesResponse{TenantID: tenantID}, nil
	}
	return &transport.ReconcileRolesResponse{
		TenantID: tenantID,
		Roles: []transport.RoleReconcileResult{
			{
				RoleID:  "role-admin",
				Name:    "admin",
				Added:   []string{"sdlc:bind"},
				Removed: []string{"sdlc:register"},
			},
			{
				RoleID:  "role-operator",
				Name:    "operator",
				Created: true,
				Added:   []string{"orchestrator:task_block"},
			},
		},
	}, nil
}

func (m *mockRoleClient) ResolvePermissions(_ context.Context, req *transport.ResolvePermissionsRequest) (*transport.ResolvePermissionsResponse, error) {
	seen := map[string]struct{}{}
	var out []string
	for _, id := range req.RoleIDs {
		r, ok := m.roles[id]
		if !ok {
			return nil, &transport.RoleNotFoundError{ID: id}
		}
		for _, p := range r.Permissions {
			if _, dup := seen[p]; dup {
				continue
			}
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return &transport.ResolvePermissionsResponse{Permissions: out}, nil
}

func (m *mockRoleClient) UpdateRole(_ context.Context, req *transport.UpdateRoleRequest) (*transport.Role, error) {
	r, ok := m.roles[req.ID]
	if !ok {
		return nil, &transport.RoleNotFoundError{ID: req.ID}
	}
	if req.Name != "" {
		r.Name = req.Name
	}
	if len(req.Permissions) > 0 {
		r.Permissions = req.Permissions
	}
	r.UpdatedAt = "2026-02-26T12:00:00Z"
	return r, nil
}

func (m *mockRoleClient) DeleteRole(_ context.Context, id string) error {
	if _, ok := m.roles[id]; !ok {
		return &transport.RoleNotFoundError{ID: id}
	}
	delete(m.roles, id)
	return nil
}

func (m *mockRoleClient) ListRoles(_ context.Context, _ *transport.ListRolesRequest) (*transport.ListRolesResponse, error) {
	var roles []*transport.Role
	for _, r := range m.roles {
		roles = append(roles, r)
	}
	return &transport.ListRolesResponse{
		Roles:   roles,
		Total:   len(roles),
		HasMore: false,
	}, nil
}

func (m *mockRoleClient) AssignRole(_ context.Context, _ uint64, _ string) error {
	return nil
}

func (m *mockRoleClient) UnassignRole(_ context.Context, _ uint64, _ string) error {
	return nil
}

func (m *mockRoleClient) ListPermissions(_ context.Context) (*transport.ListPermissionsResponse, error) {
	return &transport.ListPermissionsResponse{
		Categories: []*transport.PermissionCategory{
			{
				Name:        "Key-Value",
				Group:       "data",
				Permissions: []string{"kv:read", "kv:write", "kv:delete"},
			},
			{
				Name:        "Admin",
				Group:       "control",
				Permissions: []string{"admin:manage", "admin:drain"},
			},
		},
	}, nil
}

// ---------------------------------------------------------------------------
// Mock cert client
// ---------------------------------------------------------------------------

// mockCertClient implements transport.CertClient with in-memory state.
type mockCertClient struct {
	certs []*transport.CertRecord
}

func newMockCertClient() mockCertClient {
	return mockCertClient{
		certs: []*transport.CertRecord{
			{
				Serial:    "ABC123",
				Username:  "alice",
				TenantID:  "tenant-1",
				IssuedAt:  "2026-01-01T00:00:00Z",
				ExpiresAt: "2027-01-01T00:00:00Z",
				Revoked:   false,
			},
			{
				Serial:    "DEF456",
				Username:  "bob",
				TenantID:  "tenant-1",
				IssuedAt:  "2026-01-02T00:00:00Z",
				ExpiresAt: "2027-01-02T00:00:00Z",
				Revoked:   false,
			},
		},
	}
}

func (m *mockCertClient) IssueCert(_ context.Context, req *transport.IssueCertRequest) (*transport.EnrolledCert, error) {
	if req.Username == "" {
		return nil, errors.New("username required")
	}
	return &transport.EnrolledCert{
		Username:   req.Username,
		TenantID:   "tenant-1",
		CertPEM:    "-----BEGIN CERTIFICATE-----\nMOCKCERT\n-----END CERTIFICATE-----\n",
		Serial:     "SERIAL-001",
		Thumbprint: "mock-thumbprint",
	}, nil
}

func (m *mockCertClient) EnrollCert(_ context.Context, req *transport.EnrollCertRequest) (*transport.EnrolledCert, error) {
	if req.Username == "" {
		return nil, errors.New("username required")
	}
	return &transport.EnrolledCert{
		Username:   req.Username,
		TenantID:   "tenant-1",
		CertPEM:    req.CertPEM,
		Thumbprint: "mock-thumbprint",
	}, nil
}

func (m *mockCertClient) RevokeCert(_ context.Context, serial string) (*transport.RevokeResult, error) {
	for _, c := range m.certs {
		if c.Serial == serial {
			c.Revoked = true
			return &transport.RevokeResult{Serial: serial, RecordFound: true}, nil
		}
	}
	return nil, errors.New("certificate not found: " + serial)
}

func (m *mockCertClient) ListCerts(_ context.Context, _ string) (*transport.ListCertsResponse, error) {
	return &transport.ListCertsResponse{
		Certs: m.certs,
	}, nil
}

// ---------------------------------------------------------------------------
// Test helper
// ---------------------------------------------------------------------------

// newTestRootCmdAuth creates a root command wired to a mock auth transport
// for testing users, roles, and certs CLI commands.
func newTestRootCmdAuth() *cobra.Command {
	rootCmd := newRootCmd()

	rootCmd.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
		if cmd.Name() == "version" || cmd.Name() == "help" {
			return nil
		}

		format, _ := cmd.Root().PersistentFlags().GetString("output")
		if err := validateOutputFormat(format); err != nil {
			return err
		}
		outputFormat = format

		t, err := newMockAuthTransport()
		if err != nil {
			return err
		}

		c, err := sdk.NewClient(t)
		if err != nil {
			return err
		}

		if err := c.Connect(cmd.Context()); err != nil {
			return err
		}

		client = c
		return nil
	}

	return rootCmd
}

// ===========================================================================
// User command tests
// ===========================================================================

func TestUsersListCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "ID") || !strings.Contains(out, "USERNAME") {
		t.Fatalf("expected table headers ID and USERNAME, got: %q", out)
	}
	if !strings.Contains(out, "alice") {
		t.Fatalf("expected user alice in output, got: %q", out)
	}
	if !strings.Contains(out, "bob") {
		t.Fatalf("expected user bob in output, got: %q", out)
	}
}

func TestUsersListCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "users", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"users"`) {
		t.Fatalf("expected JSON users field, got: %q", out)
	}
	if !strings.Contains(out, `"alice"`) {
		t.Fatalf("expected alice in JSON output, got: %q", out)
	}
}

func TestUsersCreateCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "create", "--without-email-login-key", "--username", "charlie")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "charlie") {
		t.Fatalf("expected username charlie in output, got: %q", out)
	}
	if !strings.Contains(out, "ID:") {
		t.Fatalf("expected ID field in output, got: %q", out)
	}
}

func TestUsersCreateCmd_SuccessWithRoles(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "create", "--without-email-login-key", "--username", "dave", "--roles", "role-admin, role-reader")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "dave") {
		t.Fatalf("expected username dave in output, got: %q", out)
	}
	if !strings.Contains(out, "role-admin") {
		t.Fatalf("expected role-admin in output, got: %q", out)
	}
}

func TestUsersCreateCmd_MissingUsername(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "create", "--without-email-login-key")
	if err == nil {
		t.Fatal("expected error for missing --username flag")
	}
}

func TestUsersGetCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "get", "1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "alice") {
		t.Fatalf("expected username alice in output, got: %q", out)
	}
	if !strings.Contains(out, "ID:        1") {
		t.Fatalf("expected user ID 1 in output, got: %q", out)
	}
}

func TestUsersGetCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "users", "get", "1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"username"`) {
		t.Fatalf("expected JSON username field, got: %q", out)
	}
	if !strings.Contains(out, `"alice"`) {
		t.Fatalf("expected alice in JSON output, got: %q", out)
	}
}

func TestUsersGetCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "get", "999999")
	if err == nil {
		t.Fatal("expected error for nonexistent user")
	}
	var nfe *transport.UserNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected UserNotFoundError, got: %T: %v", err, err)
	}
}

func TestUsersUpdateCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "update", "1", "--username", "alice-updated")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "alice-updated") {
		t.Fatalf("expected updated username in output, got: %q", out)
	}
}

func TestUsersUpdateCmd_SuccessWithRoles(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "update", "2", "--roles", "role-admin")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "role-admin") {
		t.Fatalf("expected role-admin in output, got: %q", out)
	}
}

func TestUsersUpdateCmd_RoleBindingReplace(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "update", "1", "--role-binding", "role-a:tenant-a")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "role-a") || !strings.Contains(out, "tenant-a") {
		t.Fatalf("expected role binding in output, got: %q", out)
	}
}

func TestUsersUpdateCmd_RoleBindingInvalidFormat(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "update", "1", "--role-binding", "not-valid")
	if err == nil {
		t.Fatal("expected error for malformed --role-binding")
	}
	var target *InvalidFlagValueError
	if !errors.As(err, &target) {
		t.Fatalf("expected *InvalidFlagValueError, got %T: %v", err, err)
	}
}

func TestUsersUpdateCmd_ClearRoleBindings(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "update", "1", "--clear-role-bindings")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if strings.Contains(out, "RoleBinding:") {
		t.Fatalf("expected no RoleBinding lines after clear, got: %q", out)
	}
}

func TestUsersUpdateCmd_AttributeReplace(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "update", "1", "--attribute", "department=eng")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "department=eng") {
		t.Fatalf("expected attribute in output, got: %q", out)
	}
}

func TestUsersUpdateCmd_AttributeInvalidFormat(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "update", "1", "--attribute", "not-valid")
	if err == nil {
		t.Fatal("expected error for malformed --attribute")
	}
	var target *InvalidFlagValueError
	if !errors.As(err, &target) {
		t.Fatalf("expected *InvalidFlagValueError, got %T: %v", err, err)
	}
}

func TestUsersUpdateCmd_ClearAttributes(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "update", "1", "--clear-attributes")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if strings.Contains(out, "Attribute:") {
		t.Fatalf("expected no Attribute lines after clear, got: %q", out)
	}
}

func TestUsersDeleteCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "delete", "1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestUsersDeleteCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "delete", "999999")
	if err == nil {
		t.Fatal("expected error for deleting nonexistent user")
	}
	var nfe *transport.UserNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected UserNotFoundError, got: %T: %v", err, err)
	}
}

func TestUsersEnableCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "enable", "1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestUsersEnableCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "enable", "999999")
	if err == nil {
		t.Fatal("expected error for enabling nonexistent user")
	}
	var nfe *transport.UserNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected UserNotFoundError, got: %T: %v", err, err)
	}
}

func TestUsersDisableCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "disable", "2")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestUsersDisableCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "disable", "999999")
	if err == nil {
		t.Fatal("expected error for disabling nonexistent user")
	}
	var nfe *transport.UserNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected UserNotFoundError, got: %T: %v", err, err)
	}
}

func TestUsersSuspendCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "suspend", "2")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestUsersSuspendCmd_InvalidID(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "suspend", "not-a-number")
	var ide *InvalidUserIDError
	if !errors.As(err, &ide) {
		t.Fatalf("expected InvalidUserIDError, got: %T: %v", err, err)
	}
}

func TestUsersSuspendCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "suspend", "999999")
	var nfe *transport.UserNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected UserNotFoundError, got: %T: %v", err, err)
	}
}

func TestUsersSuspendCmd_RequiresOneArg(t *testing.T) {
	root := newTestRootCmdAuth()

	if _, err := executeCommand(root, "users", "suspend"); err == nil {
		t.Fatal("expected error when the id is missing")
	}
}

func TestUsersUnsuspendCmd_AlreadyActiveIsIdempotent(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "users", "unsuspend", "2")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestUsersUnsuspendCmd_InvalidID(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "unsuspend", "18446744073709551616")
	var ide *InvalidUserIDError
	if !errors.As(err, &ide) {
		t.Fatalf("expected InvalidUserIDError, got: %T: %v", err, err)
	}
}

func TestUsersUnsuspendCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "unsuspend", "999999")
	var nfe *transport.UserNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected UserNotFoundError, got: %T: %v", err, err)
	}
}

func TestUsersUnsuspendCmd_RequiresOneArg(t *testing.T) {
	root := newTestRootCmdAuth()

	if _, err := executeCommand(root, "users", "unsuspend", "1", "2"); err == nil {
		t.Fatal("expected error for two ids")
	}
}

// TestMockAuthTransport_SuspensionLifecycle pins the double the command tests
// run against to the store's rule, so a command test cannot pass on a double
// that accepts a transition the server refuses.
func TestMockAuthTransport_SuspensionLifecycle(t *testing.T) {
	ctx := context.Background()
	m, err := newMockAuthTransport()
	if err != nil {
		t.Fatalf("newMockAuthTransport: %v", err)
	}

	if err := m.SuspendUser(ctx, 2); err != nil {
		t.Fatalf("suspend active: %v", err)
	}
	if err := m.SuspendUser(ctx, 2); err != nil {
		t.Fatalf("suspend suspended must be idempotent: %v", err)
	}
	if err := m.UnsuspendUser(ctx, 2); err != nil {
		t.Fatalf("unsuspend suspended: %v", err)
	}
	if err := m.UnsuspendUser(ctx, 2); err != nil {
		t.Fatalf("unsuspend active must be idempotent: %v", err)
	}

	if err := m.DisableUser(ctx, 2); err != nil {
		t.Fatalf("disable: %v", err)
	}
	var lte *user.LifecycleTransitionError
	if err := m.SuspendUser(ctx, 2); !errors.As(err, &lte) {
		t.Fatalf("suspend disabled: expected LifecycleTransitionError, got: %T: %v", err, err)
	}
	if lte.From != "disabled" || lte.To != user.LifecycleSuspended {
		t.Fatalf("suspend disabled: got transition %q -> %q", lte.From, lte.To)
	}
	if err := m.UnsuspendUser(ctx, 2); !errors.As(err, &lte) {
		t.Fatalf("unsuspend disabled: expected LifecycleTransitionError, got: %T: %v", err, err)
	}
	if lte.To != user.LifecycleActive {
		t.Fatalf("unsuspend disabled: got target %q, want active", lte.To)
	}
}

func TestUsersListCmd_SuccessYAML(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "yaml", "users", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "users:") {
		t.Fatalf("expected YAML users field, got: %q", out)
	}
}

func TestUsersCreateCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "users", "create", "--without-email-login-key", "--username", "eve")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"username"`) {
		t.Fatalf("expected JSON username field, got: %q", out)
	}
	if !strings.Contains(out, `"eve"`) {
		t.Fatalf("expected eve in JSON output, got: %q", out)
	}
}

func TestUsersGetCmd_MissingArg(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "get")
	if err == nil {
		t.Fatal("expected error for missing user ID argument")
	}
}

func TestUsersDeleteCmd_MissingArg(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "users", "delete")
	if err == nil {
		t.Fatal("expected error for missing user ID argument")
	}
}

// ===========================================================================
// Role command tests
// ===========================================================================

func TestRolesListCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "ID") || !strings.Contains(out, "NAME") {
		t.Fatalf("expected table headers ID and NAME, got: %q", out)
	}
	if !strings.Contains(out, "admin") {
		t.Fatalf("expected role admin in output, got: %q", out)
	}
	if !strings.Contains(out, "reader") {
		t.Fatalf("expected role reader in output, got: %q", out)
	}
}

func TestRolesListCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "roles", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"roles"`) {
		t.Fatalf("expected JSON roles field, got: %q", out)
	}
	if !strings.Contains(out, `"admin"`) {
		t.Fatalf("expected admin in JSON output, got: %q", out)
	}
}

func TestRolesListCmd_SuccessYAML(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "yaml", "roles", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "roles:") {
		t.Fatalf("expected YAML roles field, got: %q", out)
	}
}

func TestRolesCreateCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "create", "--name", "writer", "--permissions", "kv:read,kv:write")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "writer") {
		t.Fatalf("expected role name writer in output, got: %q", out)
	}
	if !strings.Contains(out, "kv:read") {
		t.Fatalf("expected permission kv:read in output, got: %q", out)
	}
}

func TestRolesCreateCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "roles", "create", "--name", "editor", "--permissions", "kv:read,kv:write")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"name"`) {
		t.Fatalf("expected JSON name field, got: %q", out)
	}
	if !strings.Contains(out, `"editor"`) {
		t.Fatalf("expected editor in JSON output, got: %q", out)
	}
}

func TestRolesCreateCmd_MissingFlags(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "create")
	if err == nil {
		t.Fatal("expected error for missing required flags --name and --permissions")
	}
}

func TestRolesCreateCmd_MissingName(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "create", "--permissions", "kv:read")
	if err == nil {
		t.Fatal("expected error for missing --name flag")
	}
}

func TestRolesCreateCmd_MissingPermissions(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "create", "--name", "incomplete")
	if err == nil {
		t.Fatal("expected error for missing --permissions flag")
	}
}

func TestRolesGetCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "get", "role-admin")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "admin") {
		t.Fatalf("expected role name admin in output, got: %q", out)
	}
	if !strings.Contains(out, "role-admin") {
		t.Fatalf("expected role ID role-admin in output, got: %q", out)
	}
}

func TestRolesGetCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "roles", "get", "role-admin")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"name"`) {
		t.Fatalf("expected JSON name field, got: %q", out)
	}
}

func TestRolesGetCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "get", "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent role")
	}
	var nfe *transport.RoleNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected RoleNotFoundError, got: %T: %v", err, err)
	}
}

func TestRolesUpdateCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "update", "role-reader", "--name", "reader-updated")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "reader-updated") {
		t.Fatalf("expected updated name in output, got: %q", out)
	}
}

func TestRolesUpdateCmd_SuccessWithPermissions(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "update", "role-reader", "--permissions", "kv:read,kv:write")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "kv:write") {
		t.Fatalf("expected kv:write permission in output, got: %q", out)
	}
}

func TestRolesUpdateCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "update", "nonexistent", "--name", "nope")
	if err == nil {
		t.Fatal("expected error for updating nonexistent role")
	}
	var nfe *transport.RoleNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected RoleNotFoundError, got: %T: %v", err, err)
	}
}

func TestRolesDeleteCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "delete", "role-reader")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestRolesDeleteCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "delete", "nonexistent")
	if err == nil {
		t.Fatal("expected error for deleting nonexistent role")
	}
	var nfe *transport.RoleNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected RoleNotFoundError, got: %T: %v", err, err)
	}
}

func TestRolesAssignCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "assign", "--user", "1", "--role", "role-reader")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestRolesAssignCmd_MissingUser(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "assign", "--role", "role-reader")
	if err == nil {
		t.Fatal("expected error for missing --user flag")
	}
}

func TestRolesAssignCmd_MissingRole(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "assign", "--user", "1")
	if err == nil {
		t.Fatal("expected error for missing --role flag")
	}
}

func TestRolesUnassignCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "unassign", "--user", "1", "--role", "role-admin")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestRolesUnassignCmd_MissingFlags(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "unassign")
	if err == nil {
		t.Fatal("expected error for missing --user and --role flags")
	}
}

func TestRolesPermissionsCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "roles", "permissions")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "Key-Value") {
		t.Fatalf("expected Key-Value category in output, got: %q", out)
	}
	if !strings.Contains(out, "kv:read") {
		t.Fatalf("expected kv:read permission in output, got: %q", out)
	}
	if !strings.Contains(out, "Admin") {
		t.Fatalf("expected Admin category in output, got: %q", out)
	}
}

func TestRolesPermissionsCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "roles", "permissions")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"categories"`) {
		t.Fatalf("expected JSON categories field, got: %q", out)
	}
	if !strings.Contains(out, `"kv:read"`) {
		t.Fatalf("expected kv:read in JSON output, got: %q", out)
	}
}

func TestRolesPermissionsCmd_SuccessYAML(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "yaml", "roles", "permissions")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "categories:") {
		t.Fatalf("expected YAML categories field, got: %q", out)
	}
}

func TestRolesGetCmd_MissingArg(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "get")
	if err == nil {
		t.Fatal("expected error for missing role ID argument")
	}
}

func TestRolesDeleteCmd_MissingArg(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "roles", "delete")
	if err == nil {
		t.Fatal("expected error for missing role ID argument")
	}
}

// ===========================================================================
// Cert command tests
// ===========================================================================

// TestCertsIssueCmd_WithCSR_Success issues a certificate from a
// caller-supplied CSR. The server (mockCertClient) never sees a key: only
// the CSR file is read, and with --csr present --out is not required.
func TestCertsIssueCmd_WithCSR_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	_, csrPEM, err := newClientKeyAndCSR("alice")
	if err != nil {
		t.Fatalf("newClientKeyAndCSR: %v", err)
	}
	csrFile := filepath.Join(t.TempDir(), "csr.pem")
	if err := os.WriteFile(csrFile, csrPEM, 0600); err != nil {
		t.Fatalf("write csr: %v", err)
	}

	out, err := executeCommand(root, "ca", "issue", "--username", "alice", "--csr", csrFile)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "SERIAL-001") {
		t.Fatalf("expected serial number in output, got: %q", out)
	}
	if !strings.Contains(out, "Serial: SERIAL-001") {
		t.Fatalf("expected the Serial line in output, got: %q", out)
	}
	if !strings.Contains(out, "--- Certificate ---\n") || !strings.Contains(out, "CERTIFICATE") {
		t.Fatalf("expected the certificate section and PEM in output, got: %q", out)
	}
	if strings.Contains(out, "PRIVATE KEY") {
		t.Fatalf("expected no private key in output when --csr supplies the key, got: %q", out)
	}
}

func TestCertsIssueCmd_WithCSR_JSON(t *testing.T) {
	root := newTestRootCmdAuth()

	_, csrPEM, err := newClientKeyAndCSR("alice")
	if err != nil {
		t.Fatalf("newClientKeyAndCSR: %v", err)
	}
	csrFile := filepath.Join(t.TempDir(), "csr.pem")
	if err := os.WriteFile(csrFile, csrPEM, 0600); err != nil {
		t.Fatalf("write csr: %v", err)
	}

	out, err := executeCommand(root, "--output", "json", "ca", "issue", "--username", "alice", "--csr", csrFile)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"serial"`) || !strings.Contains(out, `"SERIAL-001"`) {
		t.Fatalf("expected JSON serial field SERIAL-001, got: %q", out)
	}
	if !strings.Contains(out, `"certPEM"`) {
		t.Fatalf("expected JSON certPEM field, got: %q", out)
	}
}

func TestCertsIssueCmd_MissingUsername(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "issue")
	if err == nil {
		t.Fatal("expected error for missing --username flag")
	}
}

// TestCertsIssueCmd_NoCSR_MissingOutDir asserts that, without --csr, a key
// would be generated on this machine and MUST be written somewhere: a
// missing --out is refused before any key is generated.
func TestCertsIssueCmd_NoCSR_MissingOutDir(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "issue", "--username", "alice")
	if err == nil {
		t.Fatal("expected error for missing --out without --csr")
	}
	var missing *MissingOutDirError
	if !errors.As(err, &missing) {
		t.Fatalf("expected MissingOutDirError, got: %T: %v", err, err)
	}
}

// TestCertsIssueCmd_NoCSR_GeneratesKeyLocally proves that without --csr a
// fresh key is generated HERE and written to --out as key.pem with 0600
// permissions -- it never reaches the mock server, which only receives the
// derived CSR.
func TestCertsIssueCmd_NoCSR_GeneratesKeyLocally(t *testing.T) {
	root := newTestRootCmdAuth()

	tmpDir := t.TempDir()
	outDir := filepath.Join(tmpDir, "certout")

	out, err := executeCommand(root, "ca", "issue", "--username", "alice", "--out", outDir)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "cert.pem") {
		t.Fatalf("expected cert.pem path in output, got: %q", out)
	}
	if !strings.Contains(out, "key.pem") {
		t.Fatalf("expected key.pem path in output, got: %q", out)
	}
	if !strings.Contains(out, "SERIAL-001") {
		t.Fatalf("expected serial number in output, got: %q", out)
	}

	// Verify files were written.
	certData, err := os.ReadFile(filepath.Join(outDir, "cert.pem"))
	if err != nil {
		t.Fatalf("expected cert.pem to exist: %v", err)
	}
	if !strings.Contains(string(certData), "CERTIFICATE") {
		t.Fatalf("expected certificate PEM content, got: %q", certData)
	}

	keyPath := filepath.Join(outDir, "key.pem")
	keyData, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatalf("expected key.pem to exist: %v", err)
	}
	if !strings.Contains(string(keyData), "PRIVATE KEY") {
		t.Fatalf("expected private key PEM content, got: %q", keyData)
	}

	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat key.pem: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("expected key.pem mode 0600, got %o", perm)
	}
}

// TestCertsIssueCmd_WithOutDir is retained under its historical name for the
// earlier -tenant-id-era baseline; it exercises the same no-CSR/--out path as
// TestCertsIssueCmd_NoCSR_GeneratesKeyLocally.
func TestCertsGenerateCmd_WithOutDir(t *testing.T) {
	root := newTestRootCmdAuth()

	tmpDir := t.TempDir()
	outDir := filepath.Join(tmpDir, "certout")

	out, err := executeCommand(root, "ca", "issue", "--username", "alice", "--out", outDir)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "cert.pem") {
		t.Fatalf("expected cert.pem path in output, got: %q", out)
	}
	if !strings.Contains(out, "key.pem") {
		t.Fatalf("expected key.pem path in output, got: %q", out)
	}
	if !strings.Contains(out, "SERIAL-001") {
		t.Fatalf("expected serial number in output, got: %q", out)
	}

	// Verify files were written.
	certData, err := os.ReadFile(filepath.Join(outDir, "cert.pem"))
	if err != nil {
		t.Fatalf("expected cert.pem to exist: %v", err)
	}
	if !strings.Contains(string(certData), "CERTIFICATE") {
		t.Fatalf("expected certificate PEM content, got: %q", certData)
	}

	keyData, err := os.ReadFile(filepath.Join(outDir, "key.pem"))
	if err != nil {
		t.Fatalf("expected key.pem to exist: %v", err)
	}
	if !strings.Contains(string(keyData), "PRIVATE KEY") {
		t.Fatalf("expected private key PEM content, got: %q", keyData)
	}
}

// TestCertsExportCmd_Success exercises the LOCAL build path: "ca
// export-bundle" never calls the server (go-qrdb security review -- no
// private key may reach a node), so the cert and key here must be a real,
// matching pair for cert.EncodePKCS12 to accept.
func TestCertsExportCmd_Success(t *testing.T) {
	tmpDir := t.TempDir()

	certPEM, keyPEM := generateSelfSignedCertAndKeyPEM(t)

	certFile := filepath.Join(tmpDir, "cert.pem")
	keyFile := filepath.Join(tmpDir, "key.pem")
	outFile := filepath.Join(tmpDir, "client.p12")

	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatalf("failed to write cert file: %v", err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0600); err != nil {
		t.Fatalf("failed to write key file: %v", err)
	}

	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "ca", "export-bundle",
		"--cert-pem", certFile,
		"--key-pem", keyFile,
		"--passphrase", "test-pass",
		"--out", outFile,
	)
	if fips140.Enforced() {
		// PKCS#12 export is refused outright under strict FIPS
		// enforcement; see the exemption register in
		// docs/seal/fips140-mode.md.
		var unavailable *cert.PKCS12FIPSUnavailableError
		if !errors.As(err, &unavailable) {
			t.Fatalf("expected *cert.PKCS12FIPSUnavailableError, got %T: %v (out=%q)", err, err, out)
		}
		if _, statErr := os.Stat(outFile); !os.IsNotExist(statErr) {
			t.Fatalf("no PKCS#12 file should be written when the export is refused (stat err = %v)", statErr)
		}
		return
	}
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "PKCS#12") {
		t.Fatalf("expected PKCS#12 message in output, got: %q", out)
	}
	if !strings.Contains(out, outFile) {
		t.Fatalf("expected output file path in output, got: %q", out)
	}

	// Verify PKCS#12 file was written.
	p12Data, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("expected PKCS#12 file to exist: %v", err)
	}
	if len(p12Data) == 0 {
		t.Fatal("expected non-empty PKCS#12 file")
	}
}

func TestCertsExportCmd_MissingCertPEM(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "export-bundle",
		"--key-pem", "/tmp/key.pem",
		"--passphrase", "test",
		"--out", "/tmp/out.p12",
	)
	if err == nil {
		t.Fatal("expected error for missing --cert-pem flag")
	}
}

func TestCertsExportCmd_MissingKeyPEM(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "export-bundle",
		"--cert-pem", "/tmp/cert.pem",
		"--passphrase", "test",
		"--out", "/tmp/out.p12",
	)
	if err == nil {
		t.Fatal("expected error for missing --key-pem flag")
	}
}

func TestCertsExportCmd_NonexistentCertFile(t *testing.T) {
	tmpDir := t.TempDir()
	keyFile := filepath.Join(tmpDir, "key.pem")
	if err := os.WriteFile(keyFile, []byte("key"), 0600); err != nil {
		t.Fatalf("failed to write key file: %v", err)
	}

	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "export-bundle",
		"--cert-pem", "/nonexistent/cert.pem",
		"--key-pem", keyFile,
		"--passphrase", "test",
		"--out", filepath.Join(tmpDir, "out.p12"),
	)
	if err == nil {
		t.Fatal("expected error for nonexistent cert file")
	}
	var fre *FileReadError
	if !errors.As(err, &fre) {
		t.Fatalf("expected FileReadError, got: %T: %v", err, err)
	}
}

func TestCertsRevokeCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "ca", "revoke", "--serial", "ABC123")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("expected OK output, got: %q", out)
	}
}

func TestCertsRevokeCmd_MissingSerial(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "revoke")
	if err == nil {
		t.Fatal("expected error for missing --serial flag")
	}
}

func TestCertsRevokeCmd_NotFound(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "revoke", "--serial", "UNKNOWN-SERIAL")
	if err == nil {
		t.Fatal("expected error for revoking nonexistent certificate")
	}
}

func TestCertsListCmd_Success(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "ca", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "SERIAL") || !strings.Contains(out, "USERNAME") {
		t.Fatalf("expected table headers SERIAL and USERNAME, got: %q", out)
	}
	if !strings.Contains(out, "ABC123") {
		t.Fatalf("expected cert serial ABC123 in output, got: %q", out)
	}
	if !strings.Contains(out, "alice") {
		t.Fatalf("expected username alice in output, got: %q", out)
	}
}

// TestCertRecordRow requires one column per table header, in header order,
// with the revoked flag rendered as a boolean.
func TestCertRecordRow(t *testing.T) {
	for _, tc := range []struct {
		rec  transport.CertRecord
		want []string
	}{
		{
			rec:  transport.CertRecord{Serial: "ABC123", Username: "alice", TenantID: "system", IssuedAt: "2026-01-01T00:00:00Z", ExpiresAt: "2027-01-01T00:00:00Z"},
			want: []string{"ABC123", "alice", "system", "2026-01-01T00:00:00Z", "2027-01-01T00:00:00Z", "false"},
		},
		{
			rec:  transport.CertRecord{Serial: "DEF456", Username: "bob", TenantID: "tenant-2", IssuedAt: "2025-06-01T00:00:00Z", ExpiresAt: "2026-06-01T00:00:00Z", Revoked: true},
			want: []string{"DEF456", "bob", "tenant-2", "2025-06-01T00:00:00Z", "2026-06-01T00:00:00Z", "true"},
		},
	} {
		t.Run(tc.rec.Serial, func(t *testing.T) {
			got := certRecordRow(&tc.rec)
			if strings.Join(got, "|") != strings.Join(tc.want, "|") {
				t.Fatalf("certRecordRow = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCertsListCmd_SuccessJSON(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "json", "ca", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, `"certs"`) {
		t.Fatalf("expected JSON certs field, got: %q", out)
	}
	if !strings.Contains(out, `"ABC123"`) {
		t.Fatalf("expected ABC123 in JSON output, got: %q", out)
	}
}

func TestCertsListCmd_SuccessYAML(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "--output", "yaml", "ca", "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "certs:") {
		t.Fatalf("expected YAML certs field, got: %q", out)
	}
}

func TestCertsListCmd_WithTenantFilter(t *testing.T) {
	root := newTestRootCmdAuth()

	out, err := executeCommand(root, "ca", "list", "--tenant-id", "tenant-1")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "SERIAL") {
		t.Fatalf("expected table header SERIAL, got: %q", out)
	}
}

func TestCertsGenerateCmd_WithTTL(t *testing.T) {
	root := newTestRootCmdAuth()

	outDir := filepath.Join(t.TempDir(), "certout")
	out, err := executeCommand(root, "ca", "issue", "--username", "alice", "--ttl", "8760h", "--out", outDir)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "SERIAL-001") {
		t.Fatalf("expected serial number in output, got: %q", out)
	}
}

// TestCertsGenerateCmd_WithTenantID pins the retirement of --tenant-id from
// "ca issue" (the tenant is always the caller's own; see
// cmd/qrdb/certs.go newCertsIssueCmd): the flag no longer exists, so cobra
// refuses it as unrecognized rather than accepting a cross-tenant target.
func TestCertsGenerateCmd_WithTenantID(t *testing.T) {
	root := newTestRootCmdAuth()

	_, err := executeCommand(root, "ca", "issue", "--username", "alice", "--tenant-id", "tenant-1")
	if err == nil {
		t.Fatal("expected error: --tenant-id was removed from \"ca issue\"")
	}
	if !strings.Contains(err.Error(), "tenant-id") {
		t.Fatalf("expected an unknown-flag error naming tenant-id, got: %v", err)
	}
}

// The users create/update commands must actually forward the identity flags.
//
// The flags were added to the CLI in this PR and the integration catalogue
// listed them for create but not update, so a dropped or miswired --email on
// update would not have been caught anywhere (Codex, PR #191).
func TestUsersCreate_ForwardsIdentityFlags(t *testing.T) {
	root := newTestRootCmdAuth()
	out, err := executeCommand(root, "--output", "json",
		"users", "create", "--username", "flagtest", "--email", "flag@example.com", "--name", "Flag Test")
	if err != nil {
		t.Fatalf("users create: %v (out=%s)", err, out)
	}
	if !strings.Contains(out, "flag@example.com") {
		t.Fatalf("--email did not reach the request/response path: %s", out)
	}
}

func TestUsersUpdate_ForwardsIdentityFlags(t *testing.T) {
	root := newTestRootCmdAuth()

	// User 1 is pre-seeded by the mock, as the other update tests rely on.
	out, err := executeCommand(root, "users", "update", "1",
		"--email", "updated@example.com", "--name", "Updated")
	if err != nil {
		t.Fatalf("users update: %v (out=%s)", err, out)
	}
	if !strings.Contains(out, "updated@example.com") {
		t.Fatalf("--email did not reach the request/response path: %s", out)
	}
	if !strings.Contains(out, "Updated") {
		t.Fatalf("--name did not reach the request/response path: %s", out)
	}
}

// TestBuildLoginLookupKey_ValidHex requires buildLoginLookupKey to accept a
// hex credential for each hardware login method and return its decoded bytes.
func TestBuildLoginLookupKey_ValidHex(t *testing.T) {
	tests := []struct {
		method  string
		credHex string
		want    []byte
	}{
		{method: "piv", credHex: "deadbeef", want: []byte{0xde, 0xad, 0xbe, 0xef}},
		{method: "fido2", credHex: "0102a0ff", want: []byte{0x01, 0x02, 0xa0, 0xff}},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			got, err := buildLoginLookupKey(tt.method, "", tt.credHex)
			if err != nil {
				t.Fatalf("buildLoginLookupKey(%q): %v", tt.method, err)
			}
			if !bytes.Equal(got, tt.want) {
				t.Fatalf("buildLoginLookupKey(%q) = %x, want %x", tt.method, got, tt.want)
			}
		})
	}
}
