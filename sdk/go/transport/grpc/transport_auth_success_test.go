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

package grpc

import (
	"context"
	"net"
	"reflect"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// fakeUserServicer
// ===========================================================================

type fakeUserServicer struct {
	// lastCreate/lastUpdate record what the SERVER received, so a field the
	// client dropped or the proto never carried is observable instead of
	// merely absent from the echoed response.
	lastCreate *user.CreateUserRequest
	lastUpdate *user.UpdateUserRequest
}

var _ user.UserServicer = (*fakeUserServicer)(nil)

func (f *fakeUserServicer) CreateUser(_ context.Context, req *user.CreateUserRequest) (*user.User, error) {
	f.lastCreate = req
	return &user.User{ID: 1, Username: req.Username, Email: req.Email, Name: req.Name, TenantID: req.TenantID, RoleIDs: req.RoleIDs, Lifecycle: user.LifecycleActive, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserServicer) GetUser(_ context.Context, id uint64) (*user.User, error) {
	return &user.User{ID: id, Username: "alice", TenantID: "t1", Lifecycle: user.LifecycleActive, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserServicer) GetUserByUsername(_ context.Context, tenantID, username string) (*user.User, error) {
	return &user.User{ID: 1, Username: username, TenantID: tenantID, Lifecycle: user.LifecycleActive, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserServicer) GetUserByEmail(_ context.Context, tenantID, email string) (*user.User, error) {
	normalized := user.NormalizeEmail(email)
	return &user.User{ID: 1, Username: normalized, Email: normalized, TenantID: tenantID, Lifecycle: user.LifecycleActive, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserServicer) UpdateUser(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
	return &user.User{ID: req.ID, Username: req.Username, RoleIDs: req.RoleIDs, Lifecycle: user.LifecycleActive, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserServicer) DeleteUser(_ context.Context, _ uint64) error { return nil }

func (f *fakeUserServicer) ListUsers(_ context.Context, _ *user.ListUsersRequest) (*user.ListUsersResponse, error) {
	return &user.ListUsersResponse{
		Users: []*user.User{{ID: 1, Username: "alice", Lifecycle: user.LifecycleActive, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}},
		Total: 1,
	}, nil
}

func (f *fakeUserServicer) EnableUser(_ context.Context, _ uint64) error    { return nil }
func (f *fakeUserServicer) DisableUser(_ context.Context, _ uint64) error   { return nil }
func (f *fakeUserServicer) SuspendUser(_ context.Context, _ uint64) error   { return nil }
func (f *fakeUserServicer) UnsuspendUser(_ context.Context, _ uint64) error { return nil }
func (f *fakeUserServicer) UserByCertThumbprint(_ context.Context, _ string) (*user.User, error) {
	return nil, nil
}

func (f *fakeUserServicer) AddCertBinding(_ context.Context, _ uint64, _ string, _ int64) (*user.User, error) {
	return nil, nil
}

func (f *fakeUserServicer) RemoveCertBinding(_ context.Context, _ uint64, _ string) (*user.User, error) {
	return nil, nil
}

// ===========================================================================
// fakeRoleServicer
// ===========================================================================

type fakeRoleServicer struct {
	// lastCreate/lastUpdate record what the server received, and answer, when
	// set, is the role both return.
	lastCreate *role.CreateRoleRequest
	lastUpdate *role.UpdateRoleRequest
	answer     *role.Role
}

var _ role.RoleServicer = (*fakeRoleServicer)(nil)

func (f *fakeRoleServicer) CreateRole(_ context.Context, req *role.CreateRoleRequest) (*role.Role, error) {
	f.lastCreate = req
	if f.answer != nil {
		return f.answer, nil
	}
	return &role.Role{ID: "r1", Name: req.Name, TenantID: req.TenantID, Permissions: req.Permissions, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeRoleServicer) GetRole(_ context.Context, id string) (*role.Role, error) {
	tenantID := "t1"
	if id == "r-system" {
		tenantID = "system"
	}
	return &role.Role{ID: id, Name: "admin", TenantID: tenantID, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeRoleServicer) GetRoleByName(_ context.Context, _, name string) (*role.Role, error) {
	return &role.Role{ID: "r1", Name: name, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeRoleServicer) UpdateRole(_ context.Context, req *role.UpdateRoleRequest) (*role.Role, error) {
	f.lastUpdate = req
	if f.answer != nil {
		return f.answer, nil
	}
	return &role.Role{ID: req.ID, Name: req.Name, Permissions: req.Permissions, CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeRoleServicer) DeleteRole(_ context.Context, _ string) error { return nil }

func (f *fakeRoleServicer) ListRoles(_ context.Context, _ *role.ListRolesRequest) (*role.ListRolesResponse, error) {
	return &role.ListRolesResponse{
		Roles: []*role.Role{{ID: "r1", Name: "admin", CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}},
		Total: 1,
	}, nil
}

func (f *fakeRoleServicer) ResolvePermissions(_ context.Context, _ []string) ([]permission.Permission, error) {
	return nil, nil
}

// ===========================================================================
// fakeCertProvider
// ===========================================================================

type fakeCertProvider struct{}

var _ cert.CertProvider = (*fakeCertProvider)(nil)

func (f *fakeCertProvider) IssueClientCert(_ context.Context, _ *cert.IssueRequest) (*cert.IssuedCert, error) {
	return &cert.IssuedCert{CertPEM: []byte("CERT"), Serial: "001"}, nil
}

func (f *fakeCertProvider) RevokeCert(_ context.Context, serial string) (*cert.RevokeResult, error) {
	return &cert.RevokeResult{Serial: serial}, nil
}
func (f *fakeCertProvider) IsRevoked(_ context.Context, _ string) (bool, error) { return false, nil }
func (f *fakeCertProvider) ListCerts(_ context.Context, _ string) ([]*cert.CertRecord, error) {
	return []*cert.CertRecord{
		{Serial: "001", Username: "alice", IssuedAt: time.Unix(1700000000, 0), ExpiresAt: time.Unix(1800000000, 0)},
	}, nil
}

func (f *fakeCertProvider) CACertPEM() []byte { return []byte("CA") }

// ===========================================================================
// fakeCertEnrollmentServicer
// ===========================================================================

type fakeCertEnrollmentServicer struct{}

var _ service.CertEnrollmentServicer = (*fakeCertEnrollmentServicer)(nil)

func (f *fakeCertEnrollmentServicer) SignCertificate(_ context.Context, req *service.SignCertificateRequest) (*service.EnrolledCertificate, error) {
	return &service.EnrolledCertificate{
		UserID: 1, Username: req.Username, TenantID: req.TenantID,
		CertPEM: []byte("CERT"), Serial: "001", Thumbprint: "thumb-001",
		NotAfter: time.Unix(1800000000, 0).UTC(),
	}, nil
}

func (f *fakeCertEnrollmentServicer) EnrollCertificate(_ context.Context, req *service.EnrollCertificateRequest) (*service.EnrolledCertificate, error) {
	return &service.EnrolledCertificate{
		Username: req.Username, TenantID: req.TenantID,
		CertPEM: req.CertPEM, Thumbprint: "thumb-byoc",
	}, nil
}

func (f *fakeCertEnrollmentServicer) AddTrustAnchors(_ context.Context, tenantID string, bundlePEM []byte) ([]trustanchor.Anchor, error) {
	return []trustanchor.Anchor{{Fingerprint: "fp1", Subject: "CN=ca", CertPEM: bundlePEM}}, nil
}

func (f *fakeCertEnrollmentServicer) ListTrustAnchors(_ context.Context, tenantID string) ([]trustanchor.Anchor, error) {
	return []trustanchor.Anchor{{Fingerprint: "fp1", Subject: "CN=ca"}}, nil
}

func (f *fakeCertEnrollmentServicer) RemoveTrustAnchor(_ context.Context, tenantID, fingerprint string) error {
	return nil
}

func (f *fakeCertEnrollmentServicer) IssueDelegation(_ context.Context, req *service.IssueDelegationRequest) (*service.IssuedDelegation, error) {
	return &service.IssuedDelegation{TenantID: req.TenantID, Principal: req.Principal, Scope: req.Scope}, nil
}

// ===========================================================================
// Server setup
// ===========================================================================

// sharedFakeUserServicer is the instance the server registers, so a test can
// inspect exactly what crossed the wire.
var sharedFakeUserServicer = &fakeUserServicer{}

// sharedFakeRoleServicer is the same for roles.
var sharedFakeRoleServicer = &fakeRoleServicer{}

func startUserRoleCertServer(t *testing.T) (string, func()) {
	t.Helper()
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, nil,
		grpcpkg.WithRegisterUserService(sharedFakeUserServicer),
		grpcpkg.WithRegisterRoleService(sharedFakeRoleServicer),
		grpcpkg.WithRegisterCertProvider(&fakeCertProvider{}),
		grpcpkg.WithRegisterCertEnrollment(&fakeCertEnrollmentServicer{}),
	)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), func() { srv.Stop() }
}

func connectUserTransport(t *testing.T, addr string) (*Transport, func()) {
	t.Helper()
	conn, err := googlegrpc.NewClient(addr, googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	tr := &Transport{
		config: &transport.Config{Address: addr},
		conn:   conn,
		client: pb.NewQRDBServiceClient(conn),
	}
	return tr, func() { _ = conn.Close() }
}

// ===========================================================================
// User tests
// ===========================================================================

func TestGRPCUser_AllMethods_Success(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("CreateUser", func(t *testing.T) {
		u, err := tr.CreateUser(ctx, &transport.CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: "system", RoleIDs: []string{"r-system"}})
		if err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		if u.Username != "alice" {
			t.Fatalf("Username = %q", u.Username)
		}
	})
	t.Run("GetUser", func(t *testing.T) {
		u, err := tr.GetUser(ctx, 1)
		if err != nil {
			t.Fatalf("GetUser: %v", err)
		}
		if u.ID != 1 {
			t.Fatalf("ID = %d", u.ID)
		}
	})
	t.Run("GetUserByUsername", func(t *testing.T) {
		u, err := tr.GetUserByUsername(ctx, "t1", "alice")
		if err != nil {
			t.Fatalf("GetUserByUsername: %v", err)
		}
		if u.Username != "alice" {
			t.Fatalf("Username = %q", u.Username)
		}
	})
	t.Run("UpdateUser", func(t *testing.T) {
		u, err := tr.UpdateUser(ctx, &transport.UpdateUserRequest{ID: 1, Username: "alice2"})
		if err != nil {
			t.Fatalf("UpdateUser: %v", err)
		}
		if u.ID != 1 {
			t.Fatalf("ID = %d", u.ID)
		}
	})
	t.Run("DeleteUser", func(t *testing.T) {
		if err := tr.DeleteUser(ctx, 1); err != nil {
			t.Fatalf("DeleteUser: %v", err)
		}
	})
	t.Run("ListUsers", func(t *testing.T) {
		resp, err := tr.ListUsers(ctx, &transport.ListUsersRequest{TenantID: "t1", Page: 1, PageSize: 10})
		if err != nil {
			t.Fatalf("ListUsers: %v", err)
		}
		if resp.Total != 1 {
			t.Fatalf("Total = %d", resp.Total)
		}
	})
	t.Run("EnableUser", func(t *testing.T) {
		if err := tr.EnableUser(ctx, 1); err != nil {
			t.Fatalf("EnableUser: %v", err)
		}
	})
	t.Run("DisableUser", func(t *testing.T) {
		if err := tr.DisableUser(ctx, 1); err != nil {
			t.Fatalf("DisableUser: %v", err)
		}
	})
	t.Run("SuspendUser", func(t *testing.T) {
		if err := tr.SuspendUser(ctx, 1); err != nil {
			t.Fatalf("SuspendUser: %v", err)
		}
	})
	t.Run("UnsuspendUser", func(t *testing.T) {
		if err := tr.UnsuspendUser(ctx, 1); err != nil {
			t.Fatalf("UnsuspendUser: %v", err)
		}
	})
}

// ===========================================================================
// Role tests
// ===========================================================================

func TestGRPCRole_AllMethods_Success(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("CreateRole", func(t *testing.T) {
		r, err := tr.CreateRole(ctx, &transport.CreateRoleRequest{Name: "admin", TenantID: "t1", Permissions: []string{"kv:read"}})
		if err != nil {
			t.Fatalf("CreateRole: %v", err)
		}
		if r.Name != "admin" {
			t.Fatalf("Name = %q", r.Name)
		}
	})
	t.Run("GetRole", func(t *testing.T) {
		r, err := tr.GetRole(ctx, "r1")
		if err != nil {
			t.Fatalf("GetRole: %v", err)
		}
		if r.ID != "r1" {
			t.Fatalf("ID = %q", r.ID)
		}
	})
	t.Run("UpdateRole", func(t *testing.T) {
		r, err := tr.UpdateRole(ctx, &transport.UpdateRoleRequest{ID: "r1", Name: "admin2"})
		if err != nil {
			t.Fatalf("UpdateRole: %v", err)
		}
		if r.ID != "r1" {
			t.Fatalf("ID = %q", r.ID)
		}
	})
	t.Run("DeleteRole", func(t *testing.T) {
		if err := tr.DeleteRole(ctx, "r1"); err != nil {
			t.Fatalf("DeleteRole: %v", err)
		}
	})
	t.Run("ListRoles", func(t *testing.T) {
		resp, err := tr.ListRoles(ctx, &transport.ListRolesRequest{TenantID: "t1"})
		if err != nil {
			t.Fatalf("ListRoles: %v", err)
		}
		if resp.Total != 1 {
			t.Fatalf("Total = %d", resp.Total)
		}
	})
}

// ===========================================================================
// Cert tests
// ===========================================================================

func TestGRPCCert_AllMethods_Success(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("IssueCert", func(t *testing.T) {
		enrolled, err := tr.IssueCert(ctx, &transport.IssueCertRequest{Username: "alice", CSRPEM: "csr-bytes", TTL: "1h"})
		if err != nil {
			t.Fatalf("IssueCert: %v", err)
		}
		if enrolled.Serial != "001" {
			t.Fatalf("Serial = %q", enrolled.Serial)
		}
		if enrolled.Thumbprint != "thumb-001" {
			t.Fatalf("Thumbprint = %q", enrolled.Thumbprint)
		}
		if !enrolled.NotAfter.Equal(time.Unix(1800000000, 0).UTC()) {
			t.Fatalf("NotAfter = %v", enrolled.NotAfter)
		}
	})
	t.Run("EnrollCert", func(t *testing.T) {
		enrolled, err := tr.EnrollCert(ctx, &transport.EnrollCertRequest{Username: "alice", CertPEM: "leaf-pem", ChainPEM: "chain-pem"})
		if err != nil {
			t.Fatalf("EnrollCert: %v", err)
		}
		if enrolled.Serial != "" {
			t.Fatalf("Serial = %q, want empty for a bring-your-own certificate", enrolled.Serial)
		}
		if enrolled.Thumbprint != "thumb-byoc" {
			t.Fatalf("Thumbprint = %q", enrolled.Thumbprint)
		}
	})
	t.Run("AddTrustAnchors", func(t *testing.T) {
		resp, err := tr.AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{TenantID: "t1", CertsPEM: "bundle-pem"})
		if err != nil {
			t.Fatalf("AddTrustAnchors: %v", err)
		}
		if len(resp.Anchors) != 1 || resp.Anchors[0].Fingerprint != "fp1" {
			t.Fatalf("Anchors = %+v", resp.Anchors)
		}
	})
	t.Run("ListTrustAnchors", func(t *testing.T) {
		resp, err := tr.ListTrustAnchors(ctx, "t1")
		if err != nil {
			t.Fatalf("ListTrustAnchors: %v", err)
		}
		if len(resp.Anchors) != 1 || resp.Anchors[0].Fingerprint != "fp1" {
			t.Fatalf("Anchors = %+v", resp.Anchors)
		}
	})
	t.Run("RemoveTrustAnchor", func(t *testing.T) {
		if err := tr.RemoveTrustAnchor(ctx, "t1", "fp1"); err != nil {
			t.Fatalf("RemoveTrustAnchor: %v", err)
		}
	})
	t.Run("RevokeCert", func(t *testing.T) {
		if _, err := tr.RevokeCert(ctx, "001"); err != nil {
			t.Fatalf("RevokeCert: %v", err)
		}
	})
	t.Run("ListCerts", func(t *testing.T) {
		resp, err := tr.ListCerts(ctx, "t1")
		if err != nil {
			t.Fatalf("ListCerts: %v", err)
		}
		if len(resp.Certs) != 1 {
			t.Fatalf("got %d certs", len(resp.Certs))
		}
	})
}

// roleFieldUpdates holds the three states of the descriptive role fields in an
// update: left alone, cleared and replaced.
func roleFieldUpdates() map[string]*transport.UpdateRoleRequest {
	empty, name, text := "", "Résumé", "line 1\nline 2"
	return map[string]*transport.UpdateRoleRequest{
		"left alone": {ID: "r1", Name: "n"},
		"cleared": {
			ID: "r1", Attributes: map[string]string{}, DisplayName: &empty,
			Description: &empty, Metadata: map[string]string{},
		},
		"replaced": {
			ID: "r1", Attributes: map[string]string{"Cost Center": "42"}, DisplayName: &name,
			Description: &text, Metadata: map[string]string{"managed-by": "ops"},
		},
	}
}

// describedCreate is a create that sets each descriptive field.
func describedCreate() *transport.CreateRoleRequest {
	return &transport.CreateRoleRequest{
		Name: "n", TenantID: "t1", Permissions: []string{"kv:read"},
		Attributes: map[string]string{"a": "1"}, DisplayName: "shown", Description: "why",
		Metadata: map[string]string{"m": "2"},
	}
}

// assertDescribed compares the descriptive fields of a returned role with
// those of describedCreate.
func assertDescribed(t *testing.T, call string, got *transport.Role) {
	t.Helper()
	want := describedCreate()
	if !reflect.DeepEqual(got.Attributes, want.Attributes) || !reflect.DeepEqual(got.Metadata, want.Metadata) ||
		got.DisplayName != want.DisplayName || got.Description != want.Description {
		t.Errorf("%s returned %+v, want the descriptive fields of %+v", call, got, want)
	}
}

// describedRole is the stored role that describedCreate makes.
func describedRole() *role.Role {
	c := describedCreate()
	return &role.Role{
		ID: "r1", Name: c.Name, TenantID: c.TenantID, Permissions: []permission.Permission{"kv:read"},
		Attributes: c.Attributes, DisplayName: c.DisplayName, Description: c.Description, Metadata: c.Metadata,
		CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0),
	}
}

func TestGRPCRole_FieldsPassThrough(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()
	sharedFakeRoleServicer.answer = describedRole()
	defer func() { sharedFakeRoleServicer.answer = nil }()
	ctx := context.Background()

	created, err := tr.CreateRole(ctx, describedCreate())
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	assertDescribed(t, "CreateRole", created)
	if c, want := sharedFakeRoleServicer.lastCreate, describedCreate(); !reflect.DeepEqual(c.Attributes, want.Attributes) ||
		!reflect.DeepEqual(c.Metadata, want.Metadata) || c.DisplayName != want.DisplayName || c.Description != want.Description {
		t.Errorf("the service received %+v, want the descriptive fields of %+v", c, want)
	}

	for name, req := range roleFieldUpdates() {
		t.Run(name, func(t *testing.T) {
			updated, err := tr.UpdateRole(ctx, req)
			if err != nil {
				t.Fatalf("UpdateRole: %v", err)
			}
			assertDescribed(t, "UpdateRole", updated)
			u := sharedFakeRoleServicer.lastUpdate
			if !reflect.DeepEqual(u.Attributes, req.Attributes) || !reflect.DeepEqual(u.Metadata, req.Metadata) ||
				!reflect.DeepEqual(u.DisplayName, req.DisplayName) || !reflect.DeepEqual(u.Description, req.Description) {
				t.Errorf("the service received %+v, want the descriptive fields of %+v", u, req)
			}
		})
	}
}

func TestGRPCRoleAssignment_AllMethods_Success(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("AssignRole", func(t *testing.T) {
		if err := tr.AssignRole(ctx, 1, "r1"); err != nil {
			t.Fatalf("AssignRole: %v", err)
		}
	})
	t.Run("UnassignRole", func(t *testing.T) {
		if err := tr.UnassignRole(ctx, 1, "r1"); err != nil {
			t.Fatalf("UnassignRole: %v", err)
		}
	})
	t.Run("ListPermissions", func(t *testing.T) {
		if _, err := tr.ListPermissions(ctx); err != nil {
			t.Fatalf("ListPermissions: %v", err)
		}
	})
}

// Every field this PR threads through gRPC must survive the round trip, and
// GetUserByEmail must actually reach the service.
//
// The success suite exercised CreateUser/UpdateUser without asserting the new
// fields and never called GetUserByEmail at all — so a forgotten proto field or
// a wrong request mapping would have compiled and shipped. That is exactly the
// omission the MCP client already had twice on this PR (Codex, PR #191).
func TestGRPCUser_NewIdentityFieldsRoundTrip(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("create carries email and name", func(t *testing.T) {
		u, err := tr.CreateUser(ctx, &transport.CreateUserRequest{
			Username: "alice", Email: "alice@example.com", Name: "Alice", TenantID: "t1",
		})
		if err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		got := sharedFakeUserServicer.lastCreate
		if got == nil {
			t.Fatal("server received no create")
		}
		if got.Email != "alice@example.com" {
			t.Fatalf("Email dropped on the wire: %q", got.Email)
		}
		if got.Name != "Alice" {
			t.Fatalf("Name dropped on the wire: %q", got.Name)
		}
		if u.Email != "alice@example.com" {
			t.Fatalf("Email dropped from the response: %q", u.Email)
		}
	})

	t.Run("create carries the no-email opt-in", func(t *testing.T) {
		if _, err := tr.CreateUser(ctx, &transport.CreateUserRequest{
			Username: "cert-only", WithoutEmailLoginKey: true, TenantID: "t1",
		}); err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		if !sharedFakeUserServicer.lastCreate.WithoutEmailLoginKey {
			t.Fatal("WithoutEmailLoginKey dropped — a certificate-only identity cannot be created over gRPC")
		}
	})

	t.Run("GetUserByEmail reaches the service", func(t *testing.T) {
		u, err := tr.GetUserByEmail(ctx, "t1", "alice@example.com")
		if err != nil {
			t.Fatalf("GetUserByEmail: %v", err)
		}
		if u == nil || u.ID == 0 {
			t.Fatal("GetUserByEmail returned no user")
		}
	})
}

// ReconcileBuiltInRoles satisfies role.RoleServicer; this double never drifts.
func (f *fakeRoleServicer) ReconcileBuiltInRoles(_ context.Context, tenantID string) (*role.ReconcileReport, error) {
	return &role.ReconcileReport{TenantID: tenantID}, nil
}

// TenantForSerial holds no records, so every serial is the deny-by-serial
// case. Answering otherwise would let a cross-tenant revocation pass a test
// written to catch one.
func (f *fakeCertProvider) TenantForSerial(_ context.Context, _ string) (string, bool, error) {
	return "", false, nil
}
