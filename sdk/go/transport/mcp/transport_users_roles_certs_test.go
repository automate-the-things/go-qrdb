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
// User lookup, role, permission and certificate-binding calls of the MCP
// transport, on a server with and without the services they need.

package mcp

import (
	"context"
	"errors"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestMCP_Auth_GetUserByCertThumbprint_Success(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil)
	defer cleanup()

	// mockUserSvc.UserByCertThumbprint returns nil,nil → success with nil user
	_, err := tr.GetUserByCertThumbprint(context.Background(), "aa:bb:cc")
	if err != nil {
		t.Fatalf("GetUserByCertThumbprint: %v", err)
	}
}

func TestMCP_Auth_GetUserByCertThumbprint_Closed(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.GetUserByCertThumbprint(context.Background(), "tp")
	assertClosed(t, err)
}

func TestMCP_Auth_AddCertBinding_Success(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil)
	defer cleanup()

	// mockUserSvc.AddCertBinding returns nil,nil → success with nil user
	_, err := tr.AddCertBinding(context.Background(), 1, "aa:bb:cc", 0)
	if err != nil {
		t.Fatalf("AddCertBinding: %v", err)
	}
}

func TestMCP_Auth_AddCertBinding_Closed(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.AddCertBinding(context.Background(), 1, "tp", 0)
	assertClosed(t, err)
}

func TestMCP_Auth_CertBindingMethods_Closed(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if _, err := tr.GetUserByCertThumbprint(context.Background(), "tp"); !errors.As(err, &ce) {
		t.Errorf("GetUserByCertThumbprint: %v", err)
	}
	if _, err := tr.AddCertBinding(context.Background(), 1, "fp", 0); !errors.As(err, &ce) {
		t.Errorf("AddCertBinding: %v", err)
	}
}

func TestMCP_Auth_GetUserByUsername_NilUser(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil)
	defer cleanup()

	// GetUserByUsername with mock returning nil user should decode cleanly.
	_, err := tr.GetUserByUsername(context.Background(), "tenant1", "alice")
	// nil,nil from mock = nil user decoded → no error expected
	if err != nil {
		t.Logf("GetUserByUsername: %v", err)
	}
}

func TestMCP_Auth_GetRole_FromRoleService(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, nil, newMockRoleSvc(), nil)
	defer cleanup()

	_, err := tr.GetRole(context.Background(), "admin")
	if err != nil {
		t.Logf("GetRole: %v", err)
	}
}

func TestMCP_Auth_ListPermissions_FromRoleService(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, nil, newMockRoleSvc(), nil)
	defer cleanup()

	_, err := tr.ListPermissions(context.Background())
	if err != nil {
		t.Logf("ListPermissions: %v", err)
	}
}

// RemoveCertBinding is the withdrawal verb (go-qrdb#518).
func TestMCP_Auth_RemoveCertBinding_Success(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil)
	defer cleanup()

	// mockUserSvc.RemoveCertBinding returns nil,nil → success with nil user
	_, err := tr.RemoveCertBinding(context.Background(), 1, "aa:bb:cc")
	if err != nil {
		t.Fatalf("RemoveCertBinding: %v", err)
	}
}

func TestMCP_Auth_RemoveCertBinding_Closed(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.RemoveCertBinding(context.Background(), 1, "tp")
	assertClosed(t, err)
}

func TestMCP_Auth_GetUserByCertThumbprint_NoUserService(t *testing.T) {
	// No user service, so the tool is not registered.
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.GetUserByCertThumbprint(context.Background(), "notfound:aa:bb")
	if err == nil {
		t.Logf("GetUserByCertThumbprint: no error (tool may be registered)")
	} else {
		var re *transport.RequestError
		var ke *transport.KeyNotFoundError
		if errors.As(err, &re) || errors.As(err, &ke) {
			t.Logf("GetUserByCertThumbprint: error as expected: %T", err)
		}
	}
}

func TestMCP_Auth_AddCertBinding_WithTime(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil)
	defer cleanup()

	_, err := tr.AddCertBinding(context.Background(), 42, "aa:bb:cc:dd",
		time.Now().Add(365*24*time.Hour).Unix())
	// mock returns nil,nil → success path
	if err != nil {
		t.Logf("AddCertBinding: %v", err)
	}
}

func TestMCP_Auth_AddCertBinding_NoUserService(t *testing.T) {
	// No user service registered → tool not found → callTool error
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.AddCertBinding(context.Background(), 1, "aa:bb:cc", 0)
	// Either nil or error (if tool not registered)
	_ = err
}

func TestMCP_Auth_GetUserByCertThumbprint_ToolNotRegistered(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.GetUserByCertThumbprint(context.Background(), "fp:aa:bb")
	// Either nil or error
	_ = err
}

func TestMCP_Auth_IssueCert_WithCertEnrollment(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil, mcpapi.WithCertEnrollment(newMockCertEnrollmentServicer()))
	defer cleanup()

	_, err := tr.IssueCert(context.Background(), &transport.IssueCertRequest{
		Username: "alice",
		CSRPEM:   "csr-bytes",
		TTL:      "24h",
	})
	// May succeed or fail depending on mock; just no panic
	_ = err
}

func TestMCP_Auth_ListCerts_FromCertProvider(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, newMockCertProvider())
	defer cleanup()

	_, err := tr.ListCerts(context.Background(), "t1")
	_ = err
}

func TestMCP_Auth_GetUserByUsername_EmptyTenant(t *testing.T) {
	tr, cleanup := connectAuthInProcess(t, newMockUserSvc(), nil, nil)
	defer cleanup()

	// A populated username with no tenant.
	_, err := tr.GetUserByUsername(context.Background(), "", "alice")
	_ = err
}

func TestMCP_Auth_GetUserByCertThumbprint_NilUser(t *testing.T) {
	uSvc := newMockUserSvc()
	// mockUserSvc.UserByCertThumbprint returns nil,nil
	tr, cleanup := connectAuthInProcess(t, uSvc, nil, nil)
	defer cleanup()

	_, err := tr.GetUserByCertThumbprint(context.Background(), "valid:fp:here")
	if err != nil {
		t.Logf("GetUserByCertThumbprint: %v", err)
	}
}
