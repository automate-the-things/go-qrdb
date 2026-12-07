//go:build integration

// Row #1877 (tenant-agent-role), slice 2: the built-in tenant-agent role is
// assignable only within a non-system tenant. The system tenant's would-be
// tenant-agent id is refused with *role.TenantAgentScopeError, and a
// tenant's own tenant-agent role assigned from another tenant is refused as
// an unknown role (*role.ReferenceError): the assigner's role lookup is
// confined to its own tenant, so the refusal names no other tenant. Both
// hold on the unix transport and on the embedded SDK client alike.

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
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// tenantAgentScopeText is the text of *role.TenantAgentScopeError that a
// transport carries to the CLI.
const tenantAgentScopeText = "the tenant-agent role is assignable only within a non-system tenant"

// TestTenantAgentRole_Unix_ScopeErrors drives the qrdb CLI over the node's
// unix socket: (1) the system Admin assigning the system tenant's
// tenant-agent id to a system account is refused with the scope error, not a
// permission denial; (2) tenant B's Admin assigning tenant A's tenant-agent
// role to an account of tenant B is refused as an unknown role. Neither
// account's roles change.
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
// assigns tenant A's own tenant-agent role and the account holds it.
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
		if _, err := svc.Tenant.CreateTenant(sysCtx, id, "Tenant Agent "+id, tenant.IsolationPrefix); err != nil {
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
}
