//go:build integration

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

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// TestTenantDelete_CLI_RefusesCredentials_PerProtocol: once DeleteTenant
// returns, a certificate of one of the deleted tenant's users -- a credential that
// authenticated a moment before -- is refused on every transport with the
// tenant gate's explicit deleted refusal, on the first call, not after a
// cache runs out (#1788).
func TestTenantDelete_CLI_RefusesCredentials_PerProtocol(t *testing.T) {
	t.Parallel()
	modes := map[string]func(t *testing.T) *multiProtoNode{
		"raft":       startMultiProtocolNode,
		"standalone": func(t *testing.T) *multiProtoNode { return startStandaloneModeNode(t, "pebble") },
	}
	for mode, start := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			n := start(t)
			admin := multiProtocols[0]
			base := fmt.Sprintf("tdc-%s-%d", mode, time.Now().UnixNano())
			createTenant(t, n, admin, base, "Credential Teardown "+base, "prefix", false)
			certPath, keyPath := provisionTenantIdentity(t, n, base, base+"-reader", iamPermissions)

			call := func(conn []string) (string, error) {
				return runQRDB(t, n.cli, conn, "roles", "list")
			}
			sessions := make(map[string][]string, len(multiProtocols))
			for _, proto := range multiProtocols {
				conn := tenantCLIArgsForProto(n, proto, certPath, keyPath)
				if out, err := call(conn); err != nil {
					t.Fatalf("[%s] the tenant's certificate before the delete: %v\noutput: %s", proto.name, err, out)
				}
				sessions[proto.name] = conn
			}

			if out, err := runCLIProto(t, n, admin, "tenant", "delete", base); err != nil {
				t.Fatalf("tenant delete %s: %v\noutput: %s", base, err, out)
			}
			// A certificate is refused at authentication: its trust domain
			// names a tenant that no longer exists (auth.UnknownTenantError).
			// Any identity that gets past it meets the tenant gate's deleted
			// refusal. Either way the very first call is refused.
			gone := fmt.Sprintf("tenant %q does not exist", base)
			deleted := fmt.Sprintf("%s: %s (status deleted)", tenantNotActive, base)
			for _, proto := range multiProtocols {
				out, err := call(sessions[proto.name])
				if err == nil || !(strings.Contains(out, gone) || strings.Contains(out, deleted)) {
					t.Errorf("[%s] the deleted tenant's certificate: err=%v, want %q or %q at once\noutput: %s",
						proto.name, err, gone, deleted, out)
				}
			}
			// The refusals are the credential's, not a node gone away: the
			// system admin is still served on every transport.
			for _, proto := range multiProtocols {
				if out, err := runCLIProto(t, n, proto, "tenant", "list"); err != nil {
					t.Errorf("[%s] system admin after the delete: %v\noutput: %s", proto.name, err, out)
				}
			}
		})
	}
}

// TestTenantDelete_Embedded_RefusesCredentials: an in-process caller holding
// a deleted tenant's identity is refused with *TenantNotActiveError{status
// deleted} on its first call after DeleteTenant, standalone and raft.
func TestTenantDelete_Embedded_RefusesCredentials(t *testing.T) {
	modes := map[string]func(t *testing.T, cfg *qrdbconfig.Config) (*node.Node, error){
		"standalone": func(t *testing.T, cfg *qrdbconfig.Config) (*node.Node, error) {
			return node.NewStandaloneNode(context.Background(), cfg, nil)
		},
		"raft": func(t *testing.T, cfg *qrdbconfig.Config) (*node.Node, error) {
			addr := fmt.Sprintf("127.0.0.1:%d", allocatePorts(t, 1)[0])
			cfg.Raft.ReplicaID = 1
			cfg.Raft.RaftAddress = addr
			cfg.Raft.ListenAddress = addr
			return node.NewClusteredNode(context.Background(), cfg, map[uint64]string{1: addr}, nil)
		},
	}
	for mode, open := range modes {
		t.Run(mode, func(t *testing.T) {
			cfg := qrdbconfig.DefaultConfig()
			cfg.Raft.DataDir = t.TempDir()
			cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
			cfg.Protocols.REST = false
			cfg.Protocols.GRPC = false
			cfg.Protocols.QUIC = false
			cfg.Protocols.Unix = false
			cfg.Protocols.MCP = false
			n, err := open(t, cfg)
			if err != nil {
				t.Fatalf("open %s node: %v", mode, err)
			}
			t.Cleanup(func() { _ = n.Close() })
			testEmbeddedDeleteRefusesCredentials(t, n)
		})
	}
}

func testEmbeddedDeleteRefusesCredentials(t *testing.T, n *node.Node) {
	t.Helper()
	sysCtx := tenant.WithTenantID(context.Background(), tenantid.System)
	svc := n.Services()
	adminRole, err := svc.Role.CreateRole(sysCtx, &role.CreateRoleRequest{
		Name:     "tdc-embedded-admin",
		TenantID: tenantid.System,
		Permissions: []permission.Permission{
			permission.TenantsDelete, permission.TenantsDeleteCross, permission.TenantsRead,
		},
	})
	if err != nil {
		t.Fatalf("CreateRole admin: %v", err)
	}
	adminUser, err := svc.User.CreateUser(sysCtx, &user.CreateUserRequest{
		Username: "tdc-embedded-admin",
		Email:    "tdc-embedded-admin@example.com",
		TenantID: tenantid.System,
		RoleIDs:  []string{adminRole.ID},
	})
	if err != nil {
		t.Fatalf("CreateUser admin: %v", err)
	}
	adminID := &auth.Identity{TenantID: tenantid.System, Roles: []string{adminRole.ID}}
	adminID.BindUser(adminUser.ID, adminUser.Username)
	adminCtx := auth.WithIdentity(sysCtx, adminID)
	client := n.Client()

	const tenantID = "tdc-embedded"
	if _, err := svc.Tenant.CreateTenant(sysCtx, tenantID, "Credential Teardown Embedded", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	tenantCtx := tenant.WithTenantID(context.Background(), tenantID)
	readerRole, err := svc.Role.CreateRole(tenantCtx, &role.CreateRoleRequest{
		Name: "tdc-reader", TenantID: tenantID,
		Permissions: []permission.Permission{permission.UsersRead},
	})
	if err != nil {
		t.Fatalf("CreateRole reader: %v", err)
	}
	reader, err := svc.User.CreateUser(tenantCtx, &user.CreateUserRequest{
		Username: "tdc-reader", Email: "tdc-reader@example.com",
		TenantID: tenantID, RoleIDs: []string{readerRole.ID},
	})
	if err != nil {
		t.Fatalf("CreateUser reader: %v", err)
	}
	readerID := &auth.Identity{TenantID: tenantID, Roles: []string{readerRole.ID}}
	readerID.BindUser(reader.ID, reader.Username)
	readerCtx := auth.WithIdentity(tenantCtx, readerID)
	if _, err := client.Users().GetUser(readerCtx, reader.ID); err != nil {
		t.Fatalf("GetUser as the tenant's reader before the delete: %v", err)
	}

	if err := client.Tenants().DeleteTenant(adminCtx, tenantID); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	_, err = client.Users().GetUser(readerCtx, reader.ID)
	var notActive *authmw.TenantNotActiveError
	if !errors.As(err, &notActive) || notActive.TenantID != tenantID || notActive.Status != "deleted" {
		t.Fatalf("GetUser as the deleted tenant's reader = %T(%v), want *TenantNotActiveError{%s, deleted}", err, err, tenantID)
	}
}
