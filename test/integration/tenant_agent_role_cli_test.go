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

//go:build integration

// Row #1877 (tenant-agent-role), slice 2: the built-in tenant-agent role is
// assignable only within a non-system tenant. The system tenant's would-be
// tenant-agent id is refused with *role.TenantAgentScopeError, and a
// tenant's own tenant-agent role assigned from another tenant is refused as
// an unknown role (*role.ReferenceError): the assigner's role lookup is
// confined to its own tenant, so the refusal names no other tenant. Both
// hold on the unix transport and on the embedded SDK client alike.
//
// Slice 3 (ruling 1876, item 436 (c)): the tenant-agent assigns and
// unassigns custom roles within its own permissions, and is refused every
// built-in role, to and from any account, with
// *role.TenantAgentBuiltInRoleError (a permission denial).

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// tenantAgentScopeText is the text of *role.TenantAgentScopeError that a
// transport carries to the CLI.
const tenantAgentScopeText = "the tenant-agent role is assignable only within a non-system tenant"

// TestTenantAgentRole_Unix_ScopeErrors drives the qrdb CLI over the node's
// unix socket: (1) the system Admin assigning the system tenant's
// tenant-agent id to a system account is refused with the scope error, not a
// permission denial; (2) tenant B's Admin assigning tenant A's tenant-agent
// role to an account of tenant B is refused as an unknown role; (3) tenant
// B's tenant-agent is refused a built-in role's assign and unassign with
// *role.TenantAgentBuiltInRoleError (slice 3). No account's roles change.
func TestTenantAgentRole_Unix_ScopeErrors(t *testing.T) {
	t.Parallel()
	n := startMultiProtocolNode(t)
	unix := multiProtocol{name: "unix", scheme: "unix"}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())

	// (1) The system tenant has no tenant-agent role to assign.
	sysConn := tenantCLIArgsForProto(n, unix, n.clientCert, n.clientKey)
	sysAccount := createCLIAccount(t, n, unix, sysConn, "ta-sys-"+suffix)
	before := userRoleIDs(t, unix, n, sysConn, sysAccount)
	sysAgent := role.SystemRoleID(tenantid.System, role.RoleNameTenantAgent)
	out, err := runQRDB(t, n.cli, sysConn, "roles", "assign", "--user", sysAccount, "--role", sysAgent)
	if err == nil {
		t.Fatalf("roles assign of the system tenant's tenant-agent was accepted: %s", out)
	}
	if !strings.Contains(out, tenantAgentScopeText) {
		t.Fatalf("roles assign of the system tenant's tenant-agent must carry the scope error, got: %s", out)
	}
	if lower := strings.ToLower(out); strings.Contains(lower, "permission denied") || strings.Contains(lower, "forbidden") {
		t.Fatalf("the scope error must not be a permission denial, got: %s", out)
	}
	if after := userRoleIDs(t, unix, n, sysConn, sysAccount); !slices.Equal(after, before) {
		t.Fatalf("system account roles after a refused assign = %v, want %v", after, before)
	}

	// (2) Tenant A's tenant-agent role, assigned from tenant B.
	tenantA, tenantB := "ta-a-"+suffix, "ta-b-"+suffix
	tenantAdminConn(t, n, unix, tenantA)
	connB := tenantAdminConn(t, n, unix, tenantB)
	memberB := createCLIAccount(t, n, unix, connB, "ta-member-"+suffix)
	beforeB := userRoleIDs(t, unix, n, connB, memberB)
	agentA := role.SystemRoleID(tenantA, role.RoleNameTenantAgent)
	out, err = runQRDB(t, n.cli, connB, "roles", "assign", "--user", memberB, "--role", agentA)
	if err == nil {
		t.Fatalf("roles assign of tenant A's tenant-agent from tenant B was accepted: %s", out)
	}
	// Tenant B's role lookup is confined to tenant B, so tenant A's role is
	// an unknown reference there (*role.ReferenceError, invalid argument).
	if !strings.Contains(out, "reference to unknown role "+agentA) {
		t.Fatalf("roles assign of another tenant's tenant-agent must be an unknown reference, got: %s", out)
	}
	if after := userRoleIDs(t, unix, n, connB, memberB); !slices.Equal(after, beforeB) {
		t.Fatalf("tenant B account roles after a refused assign = %v, want %v", after, beforeB)
	}

	// Tenant B's Admin assigns tenant B's own tenant-agent role.
	agentB := role.SystemRoleID(tenantB, role.RoleNameTenantAgent)
	if out, err := runQRDB(t, n.cli, connB, "roles", "assign", "--user", memberB, "--role", agentB); err != nil {
		t.Fatalf("roles assign of the tenant's own tenant-agent: %v\noutput: %s", err, out)
	}
	if ids := userRoleIDs(t, unix, n, connB, memberB); !slices.Contains(ids, agentB) {
		t.Fatalf("tenant B account roles = %v, want %s", ids, agentB)
	}

	// (3) Tenant B's tenant-agent (memberB, bound to its own certificate)
	// is refused a built-in role's assign and unassign with
	// *role.TenantAgentBuiltInRoleError (ruling 1876, item 436 (c)).
	agentConn := tenantAgentConn(t, n, unix, tenantB, "ta-agent-"+suffix)
	operatorB := role.SystemRoleID(tenantB, role.RoleNameOperator)
	for _, step := range []struct{ verb, op string }{{"assign", "assigned"}, {"unassign", "unassigned"}} {
		if step.verb == "unassign" {
			if out, err := runQRDB(t, n.cli, connB, "roles", "assign", "--user", memberB, "--role", operatorB); err != nil {
				t.Fatalf("roles assign of Operator by tenant B's Admin: %v\noutput: %s", err, out)
			}
		}
		before := userRoleIDs(t, unix, n, connB, memberB)
		out, err := runQRDB(t, n.cli, agentConn, "roles", step.verb, "--user", memberB, "--role", operatorB)
		assertGrantRefused(t, unix, "the agent's roles "+step.verb+" of Operator", out, err)
		if !strings.Contains(out, tenantAgentBuiltInText+step.op) {
			t.Fatalf("the agent's roles %s of Operator must carry the built-in role error, got: %s", step.verb, out)
		}
		if after := userRoleIDs(t, unix, n, connB, memberB); !slices.Equal(after, before) {
			t.Fatalf("tenant B account roles after the agent's refused %s = %v, want %v", step.verb, after, before)
		}
	}
}

// tenantAgentConn creates, in tenantID (whose Admin credential is
// registered), an account named name bound to its own certificate and
// holding the tenant-agent role only, and returns its CLI arguments on proto.
func tenantAgentConn(t *testing.T, n *multiProtoNode, proto multiProtocol, tenantID, name string) []string {
	t.Helper()
	cred, ok := lookupTenantAdminCred(tenantID)
	if !ok {
		t.Fatalf("no registered admin credential for tenant %s", tenantID)
	}
	adminClient := mtlsHTTPClientFromFiles(t, n.ca, cred.certPath, cred.keyPath, 15*time.Second)
	kp := n.ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(name, tenantID))
	createBoundUser(t, adminClient, n.restPort, map[string]any{
		"username":  name,
		"email":     name + "@" + tenantID + ".example.com",
		"tenant_id": tenantID,
		"role_ids":  []string{role.SystemRoleID(tenantID, role.RoleNameTenantAgent)},
	}, kp.CertPath)
	awaitTenantAccountID(t, n.restPort, tenantID, name,
		mtlsHTTPClientFromFiles(t, n.ca, kp.CertPath, kp.KeyPath, 15*time.Second))
	return tenantCLIArgsForProto(n, proto, kp.CertPath, kp.KeyPath)
}

// createCLIAccount creates an account with the qrdb CLI on conn and returns
// its id.
func createCLIAccount(t *testing.T, n *multiProtoNode, proto multiProtocol, conn []string, username string) string {
	t.Helper()
	out, err := runQRDB(t, n.cli, conn, "--output", "json", "users", "create", "--without-email-login-key", "--username", username)
	if err != nil {
		t.Fatalf("[%s] users create %s: %v\noutput: %s", proto.name, username, err, out)
	}
	var u userCLIJSON
	if jerr := json.Unmarshal([]byte(out), &u); jerr != nil {
		t.Fatalf("[%s] decode users create JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	return fmt.Sprintf("%d", u.ID)
}

// TestTenantAgentRole_Embedded_ScopeErrors drives the embedded SDK client of
// a node with every network protocol off, standalone and raft: (1) the
// system Admin assigning the system tenant's tenant-agent id is
// *sdk.RoleTenantAgentScopeError; (2) tenant B's Admin assigning tenant A's
// tenant-agent role is *role.ReferenceError; (3) tenant A's Admin
// assigns tenant A's own tenant-agent role and the account holds it; (4)
// that tenant-agent's built-in role assign and unassign are
// *sdk.RoleTenantAgentBuiltInRoleError (slice 3).
func TestTenantAgentRole_Embedded_ScopeErrors(t *testing.T) {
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
			testEmbeddedTenantAgentScope(t, n)
		})
	}
}

func testEmbeddedTenantAgentScope(t *testing.T, n *node.Node) {
	t.Helper()
	svc := n.Services()
	client := n.Client()
	sysCtx := tenant.WithTenantID(context.Background(), tenantid.System)
	if _, err := svc.Role.ReconcileBuiltInRoles(sysCtx, tenantid.System); err != nil {
		t.Fatalf("ReconcileBuiltInRoles(system): %v", err)
	}

	// adminOf creates an Admin and a member account in tenantID and returns
	// the Admin's context and the member's id.
	adminOf := func(tenantID string) (context.Context, uint64) {
		t.Helper()
		ctx := tenant.WithTenantID(context.Background(), tenantID)
		adminRole := role.SystemRoleID(tenantID, role.RoleNameAdmin)
		admin, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
			Username: "ta-admin-" + tenantID, Email: "ta-admin-" + tenantID + "@example.com",
			TenantID: tenantID, RoleIDs: []string{adminRole},
		})
		if err != nil {
			t.Fatalf("CreateUser admin (%s): %v", tenantID, err)
		}
		member, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
			Username: "ta-member-" + tenantID, Email: "ta-member-" + tenantID + "@example.com",
			TenantID: tenantID,
		})
		if err != nil {
			t.Fatalf("CreateUser member (%s): %v", tenantID, err)
		}
		id := &auth.Identity{TenantID: tenantID, Roles: []string{adminRole}}
		id.BindUser(admin.ID, admin.Username)
		return auth.WithIdentity(ctx, id), member.ID
	}
	roleIDsOf := func(ctx context.Context, id uint64) []string {
		t.Helper()
		u, err := client.Users().GetUser(ctx, id)
		if err != nil {
			t.Fatalf("GetUser %d: %v", id, err)
		}
		return u.RoleIDs
	}

	// (1) The system tenant has no tenant-agent role to assign.
	sysAdminCtx, sysMember := adminOf(tenantid.System)
	before := roleIDsOf(sysAdminCtx, sysMember)
	err := client.Roles().AssignRole(sysAdminCtx, sysMember, role.SystemRoleID(tenantid.System, sdk.RoleNameTenantAgent))
	var scope *sdk.RoleTenantAgentScopeError
	if !errors.As(err, &scope) {
		t.Fatalf("AssignRole of the system tenant's tenant-agent = %T(%v), want *sdk.RoleTenantAgentScopeError", err, err)
	}
	if after := roleIDsOf(sysAdminCtx, sysMember); !slices.Equal(after, before) {
		t.Fatalf("system account roles after a refused assign = %v, want %v", after, before)
	}

	// (2) Tenant A's tenant-agent role, assigned from tenant B.
	const tenantA, tenantB = "ta-embedded-a", "ta-embedded-b"
	for _, id := range []string{tenantA, tenantB} {
		if _, err := svc.Tenant.CreateTenant(sysCtx, id, "Tenant Agent "+id, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant %s: %v", id, err)
		}
	}
	ctxA, memberA := adminOf(tenantA)
	ctxB, memberB := adminOf(tenantB)
	agentA := role.SystemRoleID(tenantA, sdk.RoleNameTenantAgent)
	beforeB := roleIDsOf(ctxB, memberB)
	err = client.Roles().AssignRole(ctxB, memberB, agentA)
	// Tenant B's role lookup is confined to tenant B, so tenant A's role is
	// an unknown reference there: the refusal names no other tenant.
	var unknown *role.ReferenceError
	if !errors.As(err, &unknown) || unknown.RoleID != agentA {
		t.Fatalf("AssignRole of tenant A's tenant-agent from tenant B = %T(%v), want *role.ReferenceError for %s", err, err, agentA)
	}
	if after := roleIDsOf(ctxB, memberB); !slices.Equal(after, beforeB) {
		t.Fatalf("tenant B account roles after a refused assign = %v, want %v", after, beforeB)
	}

	// (3) Tenant A's Admin assigns tenant A's own tenant-agent role.
	if err := client.Roles().AssignRole(ctxA, memberA, agentA); err != nil {
		t.Fatalf("AssignRole of the tenant's own tenant-agent: %v", err)
	}
	if ids := roleIDsOf(ctxA, memberA); !slices.Contains(ids, agentA) {
		t.Fatalf("tenant A account roles = %v, want %s", ids, agentA)
	}

	// (4) memberA, now tenant A's tenant-agent, is refused a built-in role's
	// assign and unassign with *sdk.RoleTenantAgentBuiltInRoleError
	// (ruling 1876, item 436 (c)); the account's roles are unchanged.
	target, err := svc.User.CreateUser(tenant.WithTenantID(context.Background(), tenantA), &user.CreateUserRequest{
		Username: "ta-target-" + tenantA, Email: "ta-target-" + tenantA + "@example.com", TenantID: tenantA,
	})
	if err != nil {
		t.Fatalf("CreateUser target (%s): %v", tenantA, err)
	}
	operatorA := role.SystemRoleID(tenantA, sdk.RoleNameOperator)
	agentID := &auth.Identity{TenantID: tenantA, Roles: []string{agentA}}
	agentID.BindUser(memberA, "ta-member-"+tenantA)
	agentCtx := auth.WithIdentity(tenant.WithTenantID(context.Background(), tenantA), agentID)
	refused := func(op string, call func() error) {
		t.Helper()
		before := roleIDsOf(ctxA, target.ID)
		err := call()
		var builtIn *sdk.RoleTenantAgentBuiltInRoleError
		if !errors.As(err, &builtIn) || builtIn.RoleID != operatorA || builtIn.Op != op {
			t.Fatalf("the agent's Operator %s = %T(%v), want *sdk.RoleTenantAgentBuiltInRoleError", op, err, err)
		}
		if after := roleIDsOf(ctxA, target.ID); !slices.Equal(after, before) {
			t.Fatalf("tenant A account roles after the agent's refused %s = %v, want %v", op, after, before)
		}
	}
	refused("assigned", func() error { return client.Roles().AssignRole(agentCtx, target.ID, operatorA) })
	if err := client.Roles().AssignRole(ctxA, target.ID, operatorA); err != nil {
		t.Fatalf("AssignRole of Operator by tenant A's Admin: %v", err)
	}
	refused("unassigned", func() error { return client.Roles().UnassignRole(agentCtx, target.ID, operatorA) })
}

// tenantAgentKind is one tenant layout TestTenantAgentRole_CLI_PerProtocol
// covers: a shared tenant (key-prefix isolation) and an isolated tenant
// (its own raft group and barrier).
type tenantAgentKind struct {
	name, isolation string
	autoUnseal      bool
}

var tenantAgentKinds = []tenantAgentKind{
	{name: "shared", isolation: "prefix"},
	{name: "isolated", isolation: "raft", autoUnseal: true},
}

// TestTenantAgentRole_CLI_PerProtocol drives the tenant-agent built-in role
// through the qrdb CLI on every transport, on a standalone node and on a
// raft cluster, for a shared and an isolated tenant (docs/plans/1877.md,
// Tests, slice 2): the tenant Admin assigns it; its holder reads users,
// roles, permissions and audit and reads and writes keys; it is refused
// every tenant, barrier, seal, volume pool and cluster operation, another
// tenant's records, and every built-in role's assign and unassign
// (*role.TenantAgentBuiltInRoleError, slice 3); it assigns and unassigns a
// custom role within its own permissions and is refused one beyond them;
// the role cannot be
// assigned from another tenant or in the system tenant, and cannot be
// updated or deleted.
func TestTenantAgentRole_CLI_PerProtocol(t *testing.T) {
	t.Parallel()
	t.Run("standalone", func(t *testing.T) {
		t.Parallel()
		testTenantAgentPerProtocol(t, startTenantEntitlementNode(t))
	})
	t.Run("raft", func(t *testing.T) {
		t.Parallel()
		// Each node entitles tenants to raft isolation and a system-managed
		// barrier on its own default pool (the cluster's seal config is the
		// harness's, so the entitlement YAML's seal block is dropped).
		var poolDirs [3]string
		for i := range poolDirs {
			poolDirs[i] = t.TempDir()
		}
		nodes, _ := startMultiProtocolClusterWithNodeConfig(t, 0, func(i int) string {
			return strings.TrimPrefix(tenantEntitlementYAML("passphrase", poolDirs[i]), "seal:\n  enabled: true\n  strategy: passphrase\n")
		})
		createVolumePoolCLI(t, nodes[0].cli, nodes[0].cliArgsFor(multiProtocols[0]), "default")
		testTenantAgentPerProtocol(t, nodes[0])
	})
}

// testTenantAgentPerProtocol runs the tenant-agent cases on n for each
// tenant kind and each transport.
func testTenantAgentPerProtocol(t *testing.T, n *multiProtoNode) {
	t.Helper()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	setup := multiProtocols[0]

	// Another tenant, whose Admin tries to assign this tenant's role and
	// whose users the agent tries to read.
	otherID := "tao-" + suffix
	createTenant(t, n, setup, otherID, "Tenant Agent Other", "prefix", false)
	otherCred, ok := lookupTenantAdminCred(otherID)
	if !ok {
		t.Fatalf("no registered admin credential for tenant %s", otherID)
	}
	awaitTenantAdminID(t, n.restPort, otherID,
		mtlsHTTPClientFromFiles(t, n.ca, otherCred.certPath, otherCred.keyPath, 15*time.Second))

	for _, kind := range tenantAgentKinds {
		t.Run(kind.name, func(t *testing.T) {
			tenantID := "ta" + kind.name[:1] + "-" + suffix
			createTenant(t, n, setup, tenantID, "Tenant Agent "+kind.name, kind.isolation, kind.autoUnseal)
			cred, ok := lookupTenantAdminCred(tenantID)
			if !ok {
				t.Fatalf("no registered admin credential for tenant %s", tenantID)
			}
			adminClient := mtlsHTTPClientFromFiles(t, n.ca, cred.certPath, cred.keyPath, 15*time.Second)
			awaitTenantAdminID(t, n.restPort, tenantID, adminClient)

			// The agent: an account of the tenant bound to its own
			// certificate, holding tenant-agent only.
			agentRole := role.SystemRoleID(tenantID, role.RoleNameTenantAgent)
			agentName := tenantID + "-agent"
			agentKP := n.ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(agentName, tenantID))
			createBoundUser(t, adminClient, n.restPort, map[string]any{
				"username":  agentName,
				"email":     agentName + "@" + tenantID + ".example.com",
				"tenant_id": tenantID,
				"role_ids":  []string{agentRole},
			}, agentKP.CertPath)
			awaitTenantAccountID(t, n.restPort, tenantID, agentName,
				mtlsHTTPClientFromFiles(t, n.ca, agentKP.CertPath, agentKP.KeyPath, 15*time.Second))

			_, schemaKP := seatTenantProvisionerKeyPair(t, n.ca, n.restPort, tenantID, adminClient, false)

			setupConn := tenantCLIArgsForProto(n, setup, cred.certPath, cred.keyPath)
			dbName := "tadb-" + kind.name
			if out, err := runQRDB(t, n.cli, setupConn, "database", "create", dbName); err != nil {
				t.Fatalf("[%s] %s tenant: database create %s: %v\noutput: %s", setup.name, kind.name, dbName, err, out)
			}
			custom := runRoleCLI(t, n, setup, setupConn, "create", "--name", "ta-custom", "--permissions", "users:read", "--tenant-id", tenantID)
			// roles:create is not in the tenant-agent's grant set.
			wide := runRoleCLI(t, n, setup, setupConn, "create", "--name", "ta-wide", "--permissions", "users:read,roles:create", "--tenant-id", tenantID)

			for _, proto := range multiProtocols {
				t.Run(proto.name, func(t *testing.T) {
					c := tenantAgentCase{
						t: t, n: n, proto: proto, kind: kind.name, tenantID: tenantID, otherID: otherID,
						agentRole: agentRole, customRole: custom.ID, wideRole: wide.ID, dbName: dbName,
						adminConn:  tenantCLIArgsForProto(n, proto, cred.certPath, cred.keyPath),
						agentConn:  tenantCLIArgsForProto(n, proto, agentKP.CertPath, agentKP.KeyPath),
						otherConn:  tenantCLIArgsForProto(n, proto, otherCred.certPath, otherCred.keyPath),
						schemaConn: tenantCLIArgsForProto(n, proto, schemaKP.CertPath, schemaKP.KeyPath),
						agentCert:  agentKP.CertPath,
						agentKey:   agentKP.KeyPath,
					}
					c.adminAssigns()
					c.agentReadsAndWrites()
					c.agentRefusedPrivileged()
					c.agentDataFamilies()
					c.agentRefusedSchemaAndMaintenance()
					c.agentRoleChanges()
					c.foreignAndSystemAssignRefused()
					c.roleUpdateDeleteRefused()
				})
			}
		})
	}
}

// tenantAgentCase is one (topology, tenant kind, transport) case of
// TestTenantAgentRole_CLI_PerProtocol.
type tenantAgentCase struct {
	t                               *testing.T
	n                               *multiProtoNode
	proto                           multiProtocol
	kind, tenantID, otherID         string
	agentRole, customRole, dbName   string
	wideRole                        string
	adminConn, agentConn, otherConn []string
	// schemaConn is an account of the tenant holding Admin and Operator:
	// index and vector namespace creation are Operator grants.
	schemaConn []string
	// agentCert and agentKey are the agent's keypair, for its connection
	// to another node of the cluster (watchOnDatabaseReplica).
	agentCert, agentKey string
}

func (c tenantAgentCase) label() string { return "[" + c.proto.name + "] " + c.kind + " tenant: " }

// run runs the CLI on conn and fails the test on an error.
func (c tenantAgentCase) run(conn []string, args ...string) string {
	c.t.Helper()
	out, err := runQRDB(c.t, c.n.cli, conn, args...)
	if err != nil {
		c.t.Fatalf("%s%v: %v\noutput: %s", c.label(), args, err, out)
	}
	return out
}

// account creates an account of the tenant conn belongs to.
func (c tenantAgentCase) account(conn []string, name string) string {
	c.t.Helper()
	return createCLIAccount(c.t, c.n, c.proto, conn, name+"-"+c.kind[:1]+"-"+c.proto.name)
}

// adminAssigns: the tenant Admin assigns tenant-agent to an account.
func (c tenantAgentCase) adminAssigns() {
	c.t.Helper()
	member := c.account(c.adminConn, "assigned")
	c.run(c.adminConn, "roles", "assign", "--user", member, "--role", c.agentRole)
	if ids := userRoleIDs(c.t, c.proto, c.n, c.adminConn, member); !slices.Contains(ids, c.agentRole) {
		c.t.Fatalf("%saccount roles after the Admin's assign = %v, want %s", c.label(), ids, c.agentRole)
	}
}

// agentReadsAndWrites: the agent lists users, roles and permissions,
// queries audit, and puts and gets a key in a tenant database.
func (c tenantAgentCase) agentReadsAndWrites() {
	c.t.Helper()
	c.run(c.agentConn, "users", "list")
	c.run(c.agentConn, "roles", "list")
	c.run(c.agentConn, "roles", "permissions")
	c.run(c.agentConn, "audit", "query")
	key, value := "ta-key-"+c.proto.name, "ta-value-"+c.kind+"-"+c.proto.name
	// The database's group may still be electing a leader on the first
	// write: the documented retryable 503.
	if out, err := runQRDBRetryingUnavailable(c.t, c.n.cli, c.agentConn, "--database", c.dbName, "kv", "put", key, value); err != nil {
		c.t.Fatalf("%sagent kv put %s: %v\noutput: %s", c.label(), key, err, out)
	}
	if out := c.run(c.agentConn, "--database", c.dbName, "kv", "get", key); !strings.Contains(out, value) {
		c.t.Fatalf("%sagent kv get %s = %q, want %q", c.label(), key, out, value)
	}
}

// agentRefusedPrivileged: tenant, barrier, seal, volume pool and cluster
// operations and another tenant's users are permission denials.
func (c tenantAgentCase) agentRefusedPrivileged() {
	c.t.Helper()
	for _, op := range []struct {
		what string
		args []string
	}{
		{"tenant create", append([]string{"tenant", "create", "--id", c.tenantID + "-x", "--name", "Refused", "--isolation-type", "prefix"},
			adminCSRArgsForTenant(c.t, c.n, c.proto, c.tenantID+"-x-admin")...)},
		{"tenant barrier seal", []string{"tenant", "barrier-seal", "--id", c.tenantID}},
		{"database seal", []string{"database", "seal", c.dbName}},
		{"volume pool list", []string{"volume-pool", "list"}},
		{"cluster drain", []string{"admin", "drain"}},
		{"read of another tenant's users", []string{"users", "list", "--tenant-id", c.otherID}},
	} {
		out, err := runQRDB(c.t, c.n.cli, c.agentConn, op.args...)
		assertGrantRefused(c.t, c.proto, c.kind+" tenant: agent "+op.what, out, err)
	}
}

// agentDataFamilies runs one case per family slice 4 grants (ruling 1873
// item 464) as the agent, in the tenant's database: SQL on a table, watch,
// lease with a leased put, index query, time series write and query, vector
// data, and group read. Schema objects the agent may not create (the index,
// the vector namespace, the group) are created by the tenant's Admin.
func (c tenantAgentCase) agentDataFamilies() {
	c.t.Helper()
	db := []string{"--database", c.dbName}
	agent := func(args ...string) string { return c.run(c.agentConn, append(append([]string{}, db...), args...)...) }
	schema := func(args ...string) string { return c.run(c.schemaConn, append(append([]string{}, db...), args...)...) }
	p := c.proto.name

	// SQL: a statement on the kv table reads the key the agent put.
	key, value := "ta-key-"+p, "ta-value-"+c.kind+"-"+p
	if out := agent("sql", "query", "--output", "json", fmt.Sprintf("SELECT * FROM kv WHERE `key` = '%s'", key)); !strings.Contains(out, value) {
		c.t.Fatalf("%sagent sql query of %s = %q, want %q", c.label(), key, out, value)
	}

	// Lease: grant one, attach it to a put (mvcc:put_with_lease) in the
	// agent's database, replay a put with a watch and revoke the lease. A
	// watch stream is refused with the replica set, never forwarded, so in
	// the isolated tenant the watch runs on the node holding the database's
	// dedicated shard (watchOnDatabaseReplica).
	var lease leaseInfoDisplay
	if out := agent("--output", "json", "lease", "grant", "--ttl", "60"); json.Unmarshal([]byte(out), &lease) != nil || lease.ID == 0 {
		c.t.Fatalf("%sagent lease grant: %q", c.label(), out)
	}
	leaseID := fmt.Sprintf("%d", lease.ID)
	leasedKey := "ta-leased-" + p
	agent("kv", "put", leasedKey, "leased", "--lease-id", leaseID)
	if out := agent("kv", "get", leasedKey); !strings.Contains(out, "leased") {
		c.t.Fatalf("%sagent kv get %s = %q, want the leased value", c.label(), leasedKey, out)
	}
	var rev struct {
		Revision int64 `json:"revision"`
	}
	if out := agent("--output", "json", "kv", "revision"); json.Unmarshal([]byte(out), &rev) != nil {
		c.t.Fatalf("%sagent kv revision: undecodable %q", c.label(), out)
	}
	watchKey, watchValue := "ta-watch-"+p, "ta-watched-"+c.kind+"-"+p
	agent("kv", "put", watchKey, watchValue)
	c.watchOnDatabaseReplica(append(append([]string{}, db...), "watch", watchKey,
		"--start-revision", fmt.Sprintf("%d", rev.Revision+1), "--timeout", watchReplayTimeout), watchValue)
	agent("lease", "revoke", leaseID)

	// Index query: an Operator creates the index, the agent's document is
	// found by it.
	idx, field := "ta-idx-"+c.kind+"-"+p, "ta-field-"+c.kind+"-"+p
	schema("index", "create", idx, "--field", field)
	docKey := "ta-doc-" + p
	agent("kv", "put", docKey, `{"`+field+`":"wanted"}`)
	if out := agent("--output", "json", "index", "query", idx, "--value", "wanted"); !strings.Contains(out, docKey) {
		c.t.Fatalf("%sagent index query %s = %q, want %s", c.label(), idx, out, docKey)
	}

	// Time series: write a point and read it back.
	metric := "ta_metric_" + c.kind + "_" + p
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	agent("ts", "write", "--metric", metric, "--value", "42.5", "--timestamp", fmt.Sprintf("%d", ts))
	if out := agent("--output", "json", "ts", "query", "--metric", metric,
		"--start", fmt.Sprintf("%d", ts), "--end", fmt.Sprintf("%d", ts+int64(time.Minute))); !strings.Contains(out, "42.5") {
		c.t.Fatalf("%sagent ts query %s = %q, want the written 42.5", c.label(), metric, out)
	}

	// Group read: the Admin creates a group, the agent reads and lists it.
	group := "ta-grp-" + c.kind + "-" + p
	var created struct {
		ID string `json:"id"`
	}
	if out := c.run(c.adminConn, "--output", "json", "groups", "create", "--name", group); json.Unmarshal([]byte(out), &created) != nil || created.ID == "" {
		c.t.Fatalf("%sadmin groups create %s: %q", c.label(), group, out)
	}
	if out := c.run(c.agentConn, "groups", "get", created.ID); !strings.Contains(out, group) {
		c.t.Fatalf("%sagent groups get %s = %q, want %s", c.label(), created.ID, out, group)
	}
	if out := c.run(c.agentConn, "--output", "json", "groups", "list", "--page-size", "1000"); !strings.Contains(out, group) {
		c.t.Fatalf("%sagent groups list = %q, want %s", c.label(), out, group)
	}

	// Vector data: an Operator creates the namespace; the agent lists and
	// reads it, then upserts, gets, searches, lists and deletes in it. A
	// raft-isolated tenant's databases serve no vector service, so there
	// each of the agent's calls is admitted and answered "not implemented"
	// (agentVectorNotServed).
	ns := "ta-ns-" + c.kind + "-" + p
	if c.kind == "isolated" {
		c.agentVectorNotServed(db, ns)
	} else {
		c.agentVectorData(agent, schema, ns)
	}
}

// agentVectorData: in the shared tenant an Operator creates the vector
// namespace, and the agent lists and reads it, then upserts, gets,
// searches, lists and deletes in it.
func (c tenantAgentCase) agentVectorData(agent, schema func(args ...string) string, ns string) {
	c.t.Helper()
	schema("vector", "namespace", "create", "--namespace", ns, "--dimension", "4", "--distance-metric", "cosine", "--index-type", "hnsw")
	if out := agent("vector", "namespace", "list"); !strings.Contains(out, ns) {
		c.t.Fatalf("%sagent vector namespace list = %q, want %s", c.label(), out, ns)
	}
	if out := agent("vector", "namespace", "info", "--namespace", ns); !strings.Contains(out, ns) {
		c.t.Fatalf("%sagent vector namespace info %s = %q, want %s", c.label(), ns, out, ns)
	}
	agent("vector", "upsert", "--namespace", ns, "--id", "1", "--vector", "1,0,0,0")
	agent("vector", "get", "--namespace", ns, "--id", "1")
	if out := agent("--output", "json", "vector", "search", "--namespace", ns, "--vector", "1,0,0,0", "--k", "1"); !strings.Contains(out, "1") {
		c.t.Fatalf("%sagent vector search in %s = %q, want id 1", c.label(), ns, out)
	}
	agent("vector", "list", "--namespace", ns, "--limit", "10")
	agent("vector", "delete", "--namespace", ns, "--id", "1")
}

// vectorNotServed is the refusal of a vector call on a database with no
// vector service: every transport carries it.
const vectorNotServed = "vector: not implemented on this server"

// agentVectorNotServed: a raft-isolated tenant's databases are dedicated
// raft shards, which serve no vector service. Each of the agent's vector
// calls in its database is admitted by its grant (no permission denial) and
// answered "not implemented".
func (c tenantAgentCase) agentVectorNotServed(db []string, ns string) {
	c.t.Helper()
	for _, args := range [][]string{
		{"vector", "namespace", "list"},
		{"vector", "namespace", "info", "--namespace", ns},
		{"vector", "upsert", "--namespace", ns, "--id", "1", "--vector", "1,0,0,0"},
		{"vector", "get", "--namespace", ns, "--id", "1"},
		{"--output", "json", "vector", "search", "--namespace", ns, "--vector", "1,0,0,0", "--k", "1"},
		{"vector", "list", "--namespace", ns, "--limit", "10"},
		{"vector", "delete", "--namespace", ns, "--id", "1"},
	} {
		out, err := runQRDB(c.t, c.n.cli, c.agentConn, append(append([]string{}, db...), args...)...)
		if err == nil || !strings.Contains(out, vectorNotServed) {
			c.t.Fatalf("%sagent %v = %v %q, want %q", c.label(), args, err, out, vectorNotServed)
		}
	}
}

// watchOnDatabaseReplica runs the agent's watch and requires its output to
// carry want. The shared tenant's data is on every node, so its watch runs
// on c.n. An isolated tenant's database is a dedicated raft shard held by a
// replica set, and a watch stream reaching another node is refused, never
// forwarded, so the watch runs on each node of the cluster in turn until the
// one holding the shard replays the put.
func (c tenantAgentCase) watchOnDatabaseReplica(args []string, want string) {
	c.t.Helper()
	nodes := []*multiProtoNode{c.n}
	if c.kind != "shared" {
		nodes = append(nodes, c.n.clusterPeers...)
	}
	var tried []string
	for _, node := range nodes {
		conn := tenantCLIArgsForProto(node, c.proto, c.agentCert, c.agentKey)
		out, err := runQRDB(c.t, node.cli, conn, args...)
		if err == nil && strings.Contains(out, want) {
			return
		}
		tried = append(tried, fmt.Sprintf("%v: %q", err, out))
	}
	c.t.Fatalf("%sagent %v: no node replayed %q: %v", c.label(), args, want, tried)
}

// agentRefusedSchemaAndMaintenance: the slice 4 grants stop at data. The
// agent is refused an index create, a vector namespace create and a compaction
// (mvcc:compact). secrets:* has no route on any go-qrdb transport, so its
// refusal is pinned by TestTenantAgentGrants_HoldNoneOfTheRefusedPermissions.
func (c tenantAgentCase) agentRefusedSchemaAndMaintenance() {
	c.t.Helper()
	db := []string{"--database", c.dbName}
	p := c.proto.name
	for _, op := range []struct {
		what string
		args []string
	}{
		{"index create", []string{"index", "create", "ta-refused-idx-" + c.kind + "-" + p, "--field", "ta-refused-" + p}},
		{"vector namespace create", []string{"vector", "namespace", "create", "--namespace", "ta-refused-ns-" + c.kind + "-" + p,
			"--dimension", "4", "--distance-metric", "cosine", "--index-type", "hnsw"}},
		{"kv compact", []string{"kv", "compact", "--revision", "1"}},
	} {
		out, err := runQRDB(c.t, c.n.cli, c.agentConn, append(append([]string{}, db...), op.args...)...)
		assertGrantRefused(c.t, c.proto, c.kind+" tenant: agent "+op.what, out, err)
	}
}

// tenantAgentBuiltInText is the message of *role.TenantAgentBuiltInRoleError,
// up to its operation ("assigned" or "unassigned").
const tenantAgentBuiltInText = "a built-in role cannot be "

// agentRoleChanges (slice 3, ruling 1876, item 436 (c)): the agent assigns
// and unassigns no built-in role, to or from any account, refused with
// *role.TenantAgentBuiltInRoleError (a permission denial); it assigns and
// unassigns a custom role within its own permissions, and is refused a
// custom role beyond them by the grant rule.
func (c tenantAgentCase) agentRoleChanges() {
	c.t.Helper()
	admin := role.SystemRoleID(c.tenantID, role.RoleNameAdmin)
	operator := role.SystemRoleID(c.tenantID, role.RoleNameOperator)
	target := c.account(c.adminConn, "target")
	holder := c.account(c.adminConn, "holder")
	for _, r := range []string{admin, operator, c.agentRole} {
		c.run(c.adminConn, "roles", "assign", "--user", holder, "--role", r)
	}
	// refused runs the agent's verb of r on user, wants a permission
	// denial carrying want (when set), and the account's roles unchanged.
	refused := func(verb, user, r, want string) {
		c.t.Helper()
		before := userRoleIDs(c.t, c.proto, c.n, c.adminConn, user)
		out, err := runQRDB(c.t, c.n.cli, c.agentConn, "roles", verb, "--user", user, "--role", r)
		assertGrantRefused(c.t, c.proto, c.kind+" tenant: agent roles "+verb+" "+r, out, err)
		if want != "" && !strings.Contains(out, want) {
			c.t.Fatalf("%sthe agent's refused %s of %s must carry %q, got: %s", c.label(), verb, r, want, out)
		}
		if after := userRoleIDs(c.t, c.proto, c.n, c.adminConn, user); !slices.Equal(after, before) {
			c.t.Fatalf("%saccount roles after the agent's refused %s of %s = %v, want %v", c.label(), verb, r, after, before)
		}
	}
	for _, r := range []string{admin, operator, c.agentRole} {
		refused("assign", target, r, tenantAgentBuiltInText+"assigned")
		refused("unassign", holder, r, tenantAgentBuiltInText+"unassigned")
	}
	// A custom role granting more than the agent holds: the grant rule.
	refused("assign", target, c.wideRole, "")

	// A custom role within the agent's permissions.
	c.run(c.agentConn, "roles", "assign", "--user", target, "--role", c.customRole)
	if ids := userRoleIDs(c.t, c.proto, c.n, c.adminConn, target); !slices.Contains(ids, c.customRole) {
		c.t.Fatalf("%saccount roles after the agent's assign of %s = %v, want it", c.label(), c.customRole, ids)
	}
	c.run(c.agentConn, "roles", "unassign", "--user", target, "--role", c.customRole)
	if ids := userRoleIDs(c.t, c.proto, c.n, c.adminConn, target); slices.Contains(ids, c.customRole) {
		c.t.Fatalf("%saccount roles after the agent's unassign of %s = %v, want it gone", c.label(), c.customRole, ids)
	}
}

// foreignAndSystemAssignRefused: another tenant's Admin cannot assign this
// tenant's tenant-agent (an unknown reference in its own tenant), and the
// system Admin cannot assign the system tenant's tenant-agent (the scope
// error, not a permission denial).
func (c tenantAgentCase) foreignAndSystemAssignRefused() {
	c.t.Helper()
	otherMember := c.account(c.otherConn, "foreign")
	before := userRoleIDs(c.t, c.proto, c.n, c.otherConn, otherMember)
	out, err := runQRDB(c.t, c.n.cli, c.otherConn, "roles", "assign", "--user", otherMember, "--role", c.agentRole)
	if err == nil {
		c.t.Fatalf("%sanother tenant's Admin assigning this tenant's tenant-agent was accepted: %s", c.label(), out)
	}
	if !strings.Contains(out, "reference to unknown role "+c.agentRole) {
		c.t.Fatalf("%sanother tenant's Admin assigning this tenant's tenant-agent must be an unknown reference, got: %s", c.label(), out)
	}
	if after := userRoleIDs(c.t, c.proto, c.n, c.otherConn, otherMember); !slices.Equal(after, before) {
		c.t.Fatalf("%sother tenant account roles after a refused assign = %v, want %v", c.label(), after, before)
	}

	sysConn := tenantCLIArgsForProto(c.n, c.proto, c.n.clientCert, c.n.clientKey)
	sysAccount := c.account(sysConn, c.tenantID+"-sys")
	sysBefore := userRoleIDs(c.t, c.proto, c.n, sysConn, sysAccount)
	sysAgent := role.SystemRoleID(tenantid.System, role.RoleNameTenantAgent)
	out, err = runQRDB(c.t, c.n.cli, sysConn, "roles", "assign", "--user", sysAccount, "--role", sysAgent)
	if err == nil {
		c.t.Fatalf("%sthe system Admin assigning the system tenant's tenant-agent was accepted: %s", c.label(), out)
	}
	if !strings.Contains(out, tenantAgentScopeText) {
		c.t.Fatalf("%sthe system Admin assigning the system tenant's tenant-agent must carry the scope error, got: %s", c.label(), out)
	}
	if after := userRoleIDs(c.t, c.proto, c.n, sysConn, sysAccount); !slices.Equal(after, sysBefore) {
		c.t.Fatalf("%ssystem account roles after a refused assign = %v, want %v", c.label(), after, sysBefore)
	}
}

// roleUpdateDeleteRefused: neither the tenant Admin nor the agent can
// update or delete the tenant-agent role; it keeps its grant set.
func (c tenantAgentCase) roleUpdateDeleteRefused() {
	c.t.Helper()
	before := runRoleCLI(c.t, c.n, c.proto, c.adminConn, "get", c.agentRole)
	for _, who := range []struct {
		name string
		conn []string
	}{{"tenant Admin", c.adminConn}, {"agent", c.agentConn}} {
		for _, args := range [][]string{
			{"roles", "update", c.agentRole, "--permissions", "users:read"},
			{"roles", "delete", c.agentRole},
		} {
			out, err := runQRDB(c.t, c.n.cli, who.conn, args...)
			if err == nil {
				c.t.Fatalf("%s%s %v was accepted: %s", c.label(), who.name, args, out)
			}
			if who.name == "agent" {
				assertGrantRefused(c.t, c.proto, c.kind+" tenant: agent "+args[1]+" of tenant-agent", out, err)
			}
		}
	}
	after := runRoleCLI(c.t, c.n, c.proto, c.adminConn, "get", c.agentRole)
	if !stringSliceEqualUnordered(after.Permissions, before.Permissions) {
		c.t.Fatalf("%stenant-agent permissions after refused update/delete = %v, want %v", c.label(), after.Permissions, before.Permissions)
	}
}
