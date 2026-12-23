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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package mcp

import (
	"testing"
)

// ---------------------------------------------------------------------------
// WithUserService
// ---------------------------------------------------------------------------

func TestServer_WithUserService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	userSvc := &mockUserService{}

	s := NewServer(kvSvc, adminSvc, ":0", WithUserService(userSvc))

	if s.userSvc != userSvc {
		t.Error("user service not set on server")
	}

	// User tools should be registered when both user and role services are set.
	// Without roleSvc, user tools should still be registered alone.
	// Check that user management tool keys are present.
	registeredTools := s.MCPServer().ListTools()
	if _, ok := registeredTools["qrdb_user_create"]; !ok {
		t.Error("qrdb_user_create not registered")
	}
	if _, ok := registeredTools["qrdb_user_get"]; !ok {
		t.Error("qrdb_user_get not registered")
	}
}

// ---------------------------------------------------------------------------
// WithRoleService
// ---------------------------------------------------------------------------

func TestServer_WithRoleService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	userSvc := &mockUserService{}
	roleSvc := &mockRoleService{}

	s := NewServer(kvSvc, adminSvc, ":0",
		WithUserService(userSvc),
		WithRoleService(roleSvc),
	)

	if s.roleSvc != roleSvc {
		t.Error("role service not set on server")
	}
	if s.userSvc != userSvc {
		t.Error("user service not set on server")
	}

	registeredTools := s.MCPServer().ListTools()
	if _, ok := registeredTools["qrdb_role_create"]; !ok {
		t.Error("qrdb_role_create not registered")
	}
	if _, ok := registeredTools["qrdb_role_get"]; !ok {
		t.Error("qrdb_role_get not registered")
	}
}

func TestServer_WithRoleService_NoUserService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	roleSvc := &mockRoleService{}

	// Role tools require userSvc too - should not register without it.
	s := NewServer(kvSvc, adminSvc, ":0", WithRoleService(roleSvc))

	if s.roleSvc != roleSvc {
		t.Error("role service not set on server")
	}

	// Role tools should NOT be registered without user service.
	registeredTools := s.MCPServer().ListTools()
	if _, ok := registeredTools["qrdb_role_create"]; ok {
		t.Error("qrdb_role_create should NOT be registered without user service")
	}
}

// ---------------------------------------------------------------------------
// WithCertProvider
// ---------------------------------------------------------------------------

func TestServer_WithCertProvider(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	certProv := &mockCertProvider{}

	s := NewServer(kvSvc, adminSvc, ":0", WithCertProvider(certProv))

	if s.certProv != certProv {
		t.Error("cert provider not set on server")
	}

	registeredTools := s.MCPServer().ListTools()
	if _, ok := registeredTools["qrdb_cert_revoke"]; !ok {
		t.Error("qrdb_cert_revoke not registered")
	}
	if _, ok := registeredTools["qrdb_cert_list"]; !ok {
		t.Error("qrdb_cert_list not registered")
	}
	// Issuance and enrolment are a SEPARATE service (CertEnrollmentServicer,
	// WithCertEnrollment): WithCertProvider alone must not register them.
	if _, ok := registeredTools["qrdb_cert_issue"]; ok {
		t.Error("qrdb_cert_issue registered without WithCertEnrollment")
	}
}

// TestServer_WithCertEnrollment verifies the issue/enrol and trust-anchor
// tools register under their own option, independent of WithCertProvider.
func TestServer_WithCertEnrollment(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	certEnroll := &fakeCertEnrollTool{}

	s := NewServer(kvSvc, adminSvc, ":0", WithCertEnrollment(certEnroll))

	if s.certEnroll != certEnroll {
		t.Error("cert enrollment service not set on server")
	}

	registeredTools := s.MCPServer().ListTools()
	for _, name := range []string{
		"qrdb_cert_issue", "qrdb_cert_enroll",
		"qrdb_trust_anchor_add", "qrdb_trust_anchor_list", "qrdb_trust_anchor_remove",
	} {
		if _, ok := registeredTools[name]; !ok {
			t.Errorf("%s not registered", name)
		}
	}
}

// ---------------------------------------------------------------------------
// Multiple options together
// ---------------------------------------------------------------------------

func TestServer_MultipleOptions(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	userSvc := &mockUserService{}
	roleSvc := &mockRoleService{}
	certProv := &mockCertProvider{}
	barrierSvc := newMockBarrierService()
	ceremonySvc := newMockCeremonyService()
	credSvc := newMockCredentialService()
	ca := &mockCeremonyCA{}

	s := NewServer(kvSvc, adminSvc, ":0",
		WithUserService(userSvc),
		WithRoleService(roleSvc),
		WithCertProvider(certProv),
		WithBarrierService(barrierSvc),
		WithCeremonyService(ceremonySvc),
		WithCredentialService(credSvc),
		WithCeremonyCA(ca),
	)

	if s.userSvc != userSvc {
		t.Error("user service not set")
	}
	if s.roleSvc != roleSvc {
		t.Error("role service not set")
	}
	if s.certProv != certProv {
		t.Error("cert provider not set")
	}
	if s.barrierSvc != barrierSvc {
		t.Error("barrier service not set")
	}
	if s.ceremonySvc != ceremonySvc {
		t.Error("ceremony service not set")
	}
	if s.credentialSvc != credSvc {
		t.Error("credential service not set")
	}
	if s.ceremonyCA != ca {
		t.Error("ceremony CA not set")
	}

	registeredTools := s.MCPServer().ListTools()

	wantTools := []string{
		"qrdb_put", "qrdb_get", "qrdb_health",
		"qrdb_user_create", "qrdb_role_create",
		"qrdb_barrier_initialize",
		"qrdb_ceremony_initialize",
		"qrdb_credential_submit",
	}

	for _, name := range wantTools {
		if _, ok := registeredTools[name]; !ok {
			t.Errorf("tool %q not registered", name)
		}
	}
}

func TestServer_WithKVService(t *testing.T) {
	kvSvc := newMockKVService()
	s := NewServer(nil, newMockAdminService(), ":0", WithKVService(kvSvc))
	if s.kvSvc != kvSvc {
		t.Error("kvSvc not set via WithKVService")
	}
}

func TestServer_WithAdminService(t *testing.T) {
	adminSvc := newMockAdminService()
	s := NewServer(newMockKVService(), nil, ":0", WithAdminService(adminSvc))
	if s.adminSvc != adminSvc {
		t.Error("adminSvc not set via WithAdminService")
	}
}
