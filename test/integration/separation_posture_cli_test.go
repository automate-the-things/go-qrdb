// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

// The separation-of-duties posture end to end (go-qrdb#1128): what strict
// separation refuses the tenant Admin over every transport, what the standard
// posture lets an Admin holding the so role do, and that a restart under the
// other setting leaves one posture-change audit event and the new posture in
// the embedded accessor. Create-time admin-as-SO refusal and the Admin's
// grant of the so role to a fresh account are tenant_so_cli_test.go's
// (go-qrdb#1042).
package integration_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/wiring"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// postureTenant is a tenant created over one transport: its Admin's and its
// SO's connection flags and account ids, and its so role.
type postureTenant struct {
	id                string
	adminConn, soConn []string
	adminUser, soUser string
	soRole            string
	cli               string
	proto             multiProtocol
}

// createPostureTenant creates a tenant over proto whose SO is its Admin when
// adminIsSO, and a second account otherwise.
func createPostureTenant(t *testing.T, n *multiProtoNode, proto multiProtocol, prefix string, adminIsSO bool) *postureTenant {
	t.Helper()
	id := fmt.Sprintf("%s-%s-%d", prefix, proto.name, time.Now().UnixNano())
	adminCSR := tenantSOCSR(t, n, proto, id+"-admin")
	soName, soCSR := id+"-admin", adminCSR
	if !adminIsSO {
		soName, soCSR = id+"-so", tenantSOCSR(t, n, proto, id+"-so")
	}
	outDir := t.TempDir()
	if out, err := runCLIProto(t, n, proto, "tenant", "create",
		"--id", id, "--name", id, "--isolation-type", "prefix",
		"--admin-username", id+"-admin", "--admin-csr", filepath.Join(adminCSR, "csr.pem"),
		"--so-username", soName, "--so-csr", filepath.Join(soCSR, "csr.pem"), "--so-pin-file", pinFile(t, "so-pin-1234"),
		"--out", outDir,
	); err != nil {
		t.Fatalf("[%s] tenant create: %v\noutput: %s", proto.name, err, out)
	}
	pt := &postureTenant{
		id:        id,
		adminConn: tenantCLIArgsForProto(n, proto, filepath.Join(outDir, "admin-cert.pem"), filepath.Join(adminCSR, "key.pem")),
		soRole:    role.SystemRoleID(id, role.RoleNameSO),
		cli:       n.cli,
		proto:     proto,
	}
	pt.soConn = pt.adminConn
	if !adminIsSO {
		pt.soConn = tenantCLIArgsForProto(n, proto, filepath.Join(outDir, "so-cert.pem"), filepath.Join(soCSR, "key.pem"))
	}
	pt.adminUser = pt.userID(t, id+"-admin")
	pt.soUser = pt.userID(t, soName)
	return pt
}

// createPostureTenantWithoutSO creates a tenant over proto as the system
// admin with createPostureTenant's flags but no --so-* flags: the SO is
// optional in both postures. The tenant has no SO, so soConn is the admin's
// login and soUser is empty.
func createPostureTenantWithoutSO(t *testing.T, n *multiProtoNode, proto multiProtocol, prefix string) *postureTenant {
	t.Helper()
	id := fmt.Sprintf("%s-%s-%d", prefix, proto.name, time.Now().UnixNano())
	adminCSR := tenantSOCSR(t, n, proto, id+"-admin")
	outDir := t.TempDir()
	if out, err := runCLIProto(t, n, proto, "tenant", "create",
		"--id", id, "--name", id, "--isolation-type", "prefix",
		"--admin-username", id+"-admin", "--admin-csr", filepath.Join(adminCSR, "csr.pem"),
		"--out", outDir,
	); err != nil {
		t.Fatalf("[%s] tenant create without an SO: %v\noutput: %s", proto.name, err, out)
	}
	if _, err := os.Stat(filepath.Join(outDir, "so-cert.pem")); err == nil {
		t.Fatalf("[%s] tenant create without an SO wrote an SO certificate", proto.name)
	}
	pt := &postureTenant{
		id:        id,
		adminConn: tenantCLIArgsForProto(n, proto, filepath.Join(outDir, "admin-cert.pem"), filepath.Join(adminCSR, "key.pem")),
		soRole:    role.SystemRoleID(id, role.RoleNameSO),
		cli:       n.cli,
		proto:     proto,
	}
	pt.soConn = pt.adminConn
	pt.adminUser = pt.userID(t, id+"-admin")
	return pt
}

// userID answers the id of the tenant account named username, listed by the
// tenant's Admin.
func (pt *postureTenant) userID(t *testing.T, username string) string {
	t.Helper()
	out, err := runQRDB(t, pt.cli, pt.adminConn, "--output", "json", "users", "list", "--tenant-id", pt.id)
	if err != nil {
		t.Fatalf("[%s] users list: %v\noutput: %s", pt.proto.name, err, out)
	}
	var listed userListCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode users list JSON: %v\noutput: %s", pt.proto.name, jerr, out)
	}
	for _, u := range listed.Users {
		if u.Username == username {
			return fmt.Sprintf("%d", u.ID)
		}
	}
	t.Fatalf("[%s] users list has no %s: %s", pt.proto.name, username, out)
	return ""
}

// createUser creates an account in the tenant as its Admin and answers its id.
func (pt *postureTenant) createUser(t *testing.T, username string) string {
	t.Helper()
	out, err := runQRDB(t, pt.cli, pt.adminConn, "--output", "json", "users", "create", "--without-email-login-key", "--username", username)
	if err != nil {
		t.Fatalf("[%s] users create: %v\noutput: %s", pt.proto.name, err, out)
	}
	var u userCLIJSON
	if jerr := json.Unmarshal([]byte(out), &u); jerr != nil {
		t.Fatalf("[%s] decode users create JSON: %v\noutput: %s", pt.proto.name, jerr, out)
	}
	return fmt.Sprintf("%d", u.ID)
}

// holdsSO reports whether the account userID holds the tenant's so role, as
// its SO reads it.
func (pt *postureTenant) holdsSO(t *testing.T, userID string) bool {
	t.Helper()
	out, err := runQRDB(t, pt.cli, pt.soConn, "--output", "json", "users", "get", userID)
	if err != nil {
		t.Fatalf("[%s] users get %s: %v\noutput: %s", pt.proto.name, userID, err, out)
	}
	var u userCLIJSON
	if jerr := json.Unmarshal([]byte(out), &u); jerr != nil {
		t.Fatalf("[%s] decode users get JSON: %v\noutput: %s", pt.proto.name, jerr, out)
	}
	for _, id := range u.RoleIDs {
		if id == pt.soRole {
			return true
		}
	}
	return false
}

// TestSeparationPosture_CLI_StrictRefusesAdmin_PerProtocol: under strict
// separation the tenant Admin may not grant the so role to an existing Admin
// account, its own, nor perform the SO-exclusive revocation of the so role;
// the tenant's SO performs both.
func TestSeparationPosture_CLI_StrictRefusesAdmin_PerProtocol(t *testing.T) {
	t.Parallel()
	n := startStrictSeparationNode(t)
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			pt := createPostureTenant(t, n, proto, "sps", false)

			if out, err := runQRDB(t, pt.cli, pt.adminConn, "roles", "assign", "--user", pt.adminUser, "--role", pt.soRole); err == nil {
				t.Fatalf("[%s] strict separation: the Admin granted the so role to an Admin account: %s", proto.name, out)
			}
			if pt.holdsSO(t, pt.adminUser) {
				t.Fatalf("[%s] the Admin account holds the so role after a refused grant", proto.name)
			}

			if out, err := runQRDB(t, pt.cli, pt.adminConn, "roles", "unassign", "--user", pt.soUser, "--role", pt.soRole); err == nil {
				t.Fatalf("[%s] strict separation: the Admin revoked the SO's so role: %s", proto.name, out)
			}
			if !pt.holdsSO(t, pt.soUser) {
				t.Fatalf("[%s] the SO lost the so role to a refused revocation", proto.name)
			}

			// The SO cannot make the Admin an SO either: no principal holds
			// both roles under strict separation.
			if out, err := runQRDB(t, pt.cli, pt.soConn, "roles", "assign", "--user", pt.adminUser, "--role", pt.soRole); err == nil {
				t.Fatalf("[%s] strict separation: the SO granted the so role to the Admin: %s", proto.name, out)
			}
			if pt.holdsSO(t, pt.adminUser) {
				t.Fatalf("[%s] the Admin account holds the so role after the SO's refused grant", proto.name)
			}

			// roles:create and the built-in role reconcile are SO-exclusive.
			pt.soExclusiveOps(t, "admin", pt.adminConn, true)
			pt.soExclusiveOps(t, "so", pt.soConn, false)

			// Control: the SO grants and revokes the so role.
			uma := pt.createUser(t, pt.id+"-uma")
			if out, err := runQRDB(t, pt.cli, pt.soConn, "roles", "assign", "--user", uma, "--role", pt.soRole); err != nil {
				t.Fatalf("[%s] the SO granting the so role: %v\noutput: %s", proto.name, err, out)
			}
			if out, err := runQRDB(t, pt.cli, pt.soConn, "roles", "unassign", "--user", uma, "--role", pt.soRole); err != nil {
				t.Fatalf("[%s] the SO revoking the so role: %v\noutput: %s", proto.name, err, out)
			}
			if pt.holdsSO(t, uma) {
				t.Fatalf("[%s] %s holds the so role after the SO revoked it", proto.name, uma)
			}
		})
	}
}

// TestSeparationPosture_CLI_StrictTenantAgent_PerProtocol pins row #1877
// under strict separation: the tenant's Admin assigns the built-in
// tenant-agent role to an account of its tenant, and the role holds the same
// grants as in the standard posture.
func TestSeparationPosture_CLI_StrictTenantAgent_PerProtocol(t *testing.T) {
	t.Parallel()
	n := startStrictSeparationNode(t)
	want := make([]string, 0, len(permission.RolePermissions(permission.RoleTenantAgent)))
	for _, p := range permission.RolePermissions(permission.RoleTenantAgent) {
		want = append(want, string(p))
	}
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			pt := createPostureTenant(t, n, proto, "spa", false)
			agentRole := role.SystemRoleID(pt.id, role.RoleNameTenantAgent)

			if got := runRoleCLI(t, n, proto, pt.adminConn, "get", agentRole); !stringSliceEqualUnordered(got.Permissions, want) {
				t.Fatalf("[%s] strict separation: tenant-agent permissions = %v, want %v", proto.name, got.Permissions, want)
			}

			agent := pt.createUser(t, pt.id+"-agent")
			if out, err := runQRDB(t, pt.cli, pt.adminConn, "roles", "assign", "--user", agent, "--role", agentRole); err != nil {
				t.Fatalf("[%s] strict separation: the Admin assigning tenant-agent: %v\noutput: %s", proto.name, err, out)
			}
			if ids := userRoleIDs(t, proto, n, pt.adminConn, agent); !stringSliceContains(ids, agentRole) {
				t.Fatalf("[%s] strict separation: account %s roles = %v, want %s", proto.name, agent, ids, agentRole)
			}
		})
	}
}

// TestSeparationPosture_CLI_SystemSO_PerProtocol drives the system SO a
// strict node's ceremony enrolled (#1128) over every transport: it creates
// a system role and runs the system tenant's built-in role reconcile, each
// of which strict separation refuses the system Admin, and proves the
// all-tenants reconcile (roles:reconcile_all), the system Admin's in the
// standard posture, SO-only here: the system Admin is refused it and the
// system SO runs it.
func TestSeparationPosture_CLI_SystemSO_PerProtocol(t *testing.T) {
	t.Parallel()
	n := startStrictSeparationNode(t)
	if n.systemSOCert == "" {
		t.Fatal("the strict node enrolled no system SO")
	}
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			pt := createPostureTenant(t, n, proto, "sso", false)
			soConn := tenantCLIArgsForProto(n, proto, n.systemSOCert, n.systemSOKey)
			denied := func(caller, name, out string, err error) {
				t.Helper()
				requireSORefusal(t, proto.name, name+" as the system "+caller, out, err)
			}
			ops := func(caller string) map[string][]string {
				return map[string][]string{
					"roles create": {"roles", "create", "--name", pt.id + "-" + caller + "-sysauditor",
						"--permissions", "audit:read", "--tenant-id", "system"},
					// The per-tenant reconcile is the caller's own tenant's.
					"roles reconcile --tenant": {"roles", "reconcile", "--tenant", "system"},
				}
			}
			for name, args := range ops("admin") {
				out, err := runCLIProto(t, n, proto, args...)
				denied("Admin", name, out, err)
			}
			for name, args := range ops("so") {
				if out, err := runQRDB(t, n.cli, soConn, args...); err != nil {
					t.Fatalf("[%s] %s as the system SO: %v\noutput: %s", proto.name, name, err, out)
				}
			}

			// The all-tenants pass, which reaches pt's, is the system
			// Admin's in the standard posture; under strict separation it
			// is the system SO's only: the Admin is refused and the SO runs
			// it.
			allTenants := []string{"roles", "reconcile", "--all-tenants"}
			out, err := runCLIProto(t, n, proto, allTenants...)
			denied("Admin", "roles reconcile --all-tenants", out, err)
			if out, err := runQRDB(t, n.cli, soConn, allTenants...); err != nil {
				t.Fatalf("[%s] roles reconcile --all-tenants as the system SO: %v\noutput: %s", proto.name, err, out)
			}
		})
	}
}

// TestSeparationPosture_CLI_StrictWithoutSO_PerProtocol drives, over every
// transport, a strict daemon whose ceremony named no SO, and a tenant
// created on it with no SO (#1129): the SO is optional in both postures, so
// both boot and serve, and strict separation keeps the SO-exclusive
// operations to an SO, so the system Admin and the tenant Admin are each
// refused them with the typed SO refusal.
func TestSeparationPosture_CLI_StrictWithoutSO_PerProtocol(t *testing.T) {
	t.Parallel()
	n := startStrictSeparationNodeWithoutSO(t)
	if n.systemSOCert != "" {
		t.Fatal("the strict node without an SO enrolled a system SO")
	}
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			assertNoSystemSOHolder(t, n, proto)
			ops := map[string][]string{
				"roles create": {"roles", "create", "--name", fmt.Sprintf("nso-%s-%d-sysauditor", proto.name, time.Now().UnixNano()),
					"--permissions", "audit:read", "--tenant-id", "system"},
				"roles reconcile --tenant":      {"roles", "reconcile", "--tenant", "system"},
				"roles reconcile --all-tenants": {"roles", "reconcile", "--all-tenants"},
			}
			for name, args := range ops {
				out, err := runCLIProto(t, n, proto, args...)
				requireSORefusal(t, proto.name, name+" as the system Admin of a node without an SO", out, err)
			}

			pt := createPostureTenantWithoutSO(t, n, proto, "nso")
			pt.soExclusiveOps(t, "admin", pt.adminConn, true)
		})
	}
}

// assertNoSystemSOHolder asks the node itself, over the CLI on proto, who
// holds the system tenant's SO role, and fails if anyone does or if a user
// named as one of the harness's system SOs exists: a strict daemon booted
// without an SO must have none (docs/SPEC.md: the SO is optional).
func assertNoSystemSOHolder(t *testing.T, n *multiProtoNode, proto multiProtocol) {
	t.Helper()
	soRoleID := role.SystemRoleID("system", role.RoleNameSO)
	out, err := runCLIProto(t, n, proto, "--output", "json", "users", "list", "--tenant-id", "system")
	if err != nil {
		t.Fatalf("[%s] users list --tenant-id system: %v\noutput: %s", proto.name, err, out)
	}
	var users userListCLIJSON
	if jerr := json.Unmarshal([]byte(out), &users); jerr != nil {
		t.Fatalf("[%s] decode users list JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if users.HasMore {
		t.Fatalf("[%s] users list --tenant-id system is paged; the no-SO check needs every user: %s", proto.name, out)
	}
	for _, u := range users.Users {
		if u.Username == systemSOUsername || u.Username == systemSOUser {
			t.Errorf("[%s] the strict node without an SO lists the system SO user %q", proto.name, u.Username)
		}
		for _, id := range u.RoleIDs {
			if id == soRoleID {
				t.Errorf("[%s] the strict node without an SO has an SO holder: user %q holds the so role", proto.name, u.Username)
			}
		}
	}
}

// TestSeparationPosture_EmbeddedStrictBootsWithoutSO boots an embedded node
// under strict separation with no system SO: first boot succeeds and enrols
// none, since the SO is optional in both postures (SPEC row 124).
func TestSeparationPosture_EmbeddedStrictBootsWithoutSO(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Auth.SeparationOfDuties = true
	n, err := node.NewStandaloneNode(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	defer func() { _ = n.Close() }()
	svcs := n.Services()
	result, err := n.FirstBoot(context.Background(), firstboot.Dependencies{
		Tenants: svcs.Tenant, Users: n.UserService(), Roles: svcs.Role, RoleResolver: svcs.Role,
		Logger: slog.New(slog.DiscardHandler), SeparationOfDuties: true,
	})
	if err != nil {
		t.Fatalf("strict first boot without an SO = %v, want success", err)
	}
	if result.SOCreated {
		t.Fatal("strict first boot enrolled an SO it was not given")
	}
}

// TestSeparationPosture_CLI_StandardAdminHoldingSO_PerProtocol: under the
// standard posture an Admin that is its tenant's SO grants and revokes the so
// role, the operations strict separation keeps to an SO that is not the
// Admin.
func TestSeparationPosture_CLI_StandardAdminHoldingSO_PerProtocol(t *testing.T) {
	t.Parallel()
	n := startMultiProtocolNode(t)
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			pt := createPostureTenant(t, n, proto, "spa", true)
			if !pt.holdsSO(t, pt.adminUser) {
				t.Fatalf("[%s] the Admin created as the SO does not hold the so role", proto.name)
			}
			uma := pt.createUser(t, pt.id+"-uma")
			if out, err := runQRDB(t, pt.cli, pt.adminConn, "roles", "assign", "--user", uma, "--role", pt.soRole); err != nil {
				t.Fatalf("[%s] the Admin holding SO granting the so role: %v\noutput: %s", proto.name, err, out)
			}
			if !pt.holdsSO(t, uma) {
				t.Fatalf("[%s] %s lacks the so role after the grant", proto.name, uma)
			}
			if out, err := runQRDB(t, pt.cli, pt.adminConn, "roles", "unassign", "--user", uma, "--role", pt.soRole); err != nil {
				t.Fatalf("[%s] the Admin holding SO revoking the so role: %v\noutput: %s", proto.name, err, out)
			}
			if pt.holdsSO(t, uma) {
				t.Fatalf("[%s] %s holds the so role after the revocation", proto.name, uma)
			}
			pt.soExclusiveOps(t, "admin", pt.adminConn, false)

			// In the standard posture the all-tenants built-in role
			// reconcile (roles:reconcile_all) is the system Admin's.
			if out, err := runCLIProto(t, n, proto, "roles", "reconcile", "--all-tenants"); err != nil {
				t.Fatalf("[%s] standard posture: roles reconcile --all-tenants as the system Admin: %v\noutput: %s", proto.name, err, out)
			}
		})
	}
}

// soExclusiveOps runs the SO-exclusive role operations, roles create and
// roles reconcile, as the caller conn names, and asserts each is refused as a
// permission denial (refused) or succeeds.
func (pt *postureTenant) soExclusiveOps(t *testing.T, caller string, conn []string, refused bool) {
	t.Helper()
	// The role carries audit:read, which the SO role holds: a grantor may
	// grant only permissions it holds (#1278), so a permission outside the
	// caller's holdings would be refused whatever the posture.
	ops := map[string][]string{
		"roles create":    {"roles", "create", "--name", pt.id + "-" + caller + "-auditor", "--permissions", "audit:read", "--tenant-id", pt.id},
		"roles reconcile": {"roles", "reconcile", "--tenant", pt.id},
	}
	for name, args := range ops {
		out, err := runQRDB(t, pt.cli, conn, args...)
		if !refused {
			if err != nil {
				t.Fatalf("[%s] %s as %s: %v\noutput: %s", pt.proto.name, name, caller, err, out)
			}
			continue
		}
		requireSORefusal(t, pt.proto.name, name+" as "+caller, out, err)
	}
}

// requireSORefusal asserts that what was refused with the typed SO refusal
// every transport carries (auth.SORoleRequiredError's "SO role required" or
// auth.SORoleConflictError's "separation of duties: ..."), not merely with a
// non-zero exit or some other permission denial: a refusal for another
// reason (a grantor's holdings, a missing permission) would pass a looser
// check with the SO gate removed.
func requireSORefusal(t *testing.T, proto, what, out string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("[%s] strict separation: %s ran: %s", proto, what, out)
	}
	lower := strings.ToLower(out)
	if !strings.Contains(lower, "so role required") && !strings.Contains(lower, "separation of duties") {
		t.Fatalf("[%s] %s must be refused with the typed SO refusal, got: %s", proto, what, out)
	}
}

// postureChanges answers the posture-change events the node's audit log
// holds, queried over proto.
func postureChanges(t *testing.T, n *multiProtoNode, proto multiProtocol) []auditEventCLIJSON {
	t.Helper()
	out, err := runCLIProto(t, n, proto, "--output", "json", "audit", "query",
		"--action", wiring.ActionSeparationPostureChange, "--limit", "1000")
	if err != nil {
		t.Fatalf("[%s] audit query: %v\noutput: %s", proto.name, err, out)
	}
	var page auditPageCLIJSON
	if jerr := json.Unmarshal([]byte(out), &page); jerr != nil {
		t.Fatalf("[%s] decode audit query JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	return page.Events
}

// countPosture counts the events recording a change from previous to next.
func countPosture(events []auditEventCLIJSON, previous, next string) int {
	n := 0
	for _, ev := range events {
		if ev.Attributes["previous"] == previous && ev.Attributes["posture"] == next {
			n++
		}
	}
	return n
}

// TestSeparationPosture_CLI_RestartFlipAudited: a daemon booted under strict
// separation and restarted under the standard posture leaves exactly one
// strict-to-standard posture-change event, read over every transport; a
// further restart under the same setting adds none.
func TestSeparationPosture_CLI_RestartFlipAudited(t *testing.T) {
	t.Parallel()
	n := startStrictSeparationNode(t)

	if err := os.WriteFile(n.configPath, []byte(strings.Replace(mustReadFile(t, n.configPath), strictSeparationYAML, "", 1)), 0o600); err != nil {
		t.Fatalf("rewrite config: %v", err)
	}
	// n.strictSeparation stays set: the system admin first boot created
	// under strict separation still holds no data permission, which is what
	// the restart's readiness probe asks.
	n.restart(t, "[posture-flip] ")

	var total int
	for _, proto := range multiProtocols {
		events := postureChanges(t, n, proto)
		if got := countPosture(events, wiring.PostureStrict, wiring.PostureStandard); got != 1 {
			t.Fatalf("[%s] strict-to-standard events = %d, want 1: %+v", proto.name, got, events)
		}
		total = len(events)
	}

	n.restart(t, "[posture-same] ")
	for _, proto := range multiProtocols {
		if got := len(postureChanges(t, n, proto)); got != total {
			t.Fatalf("[%s] posture-change events after an unchanged restart = %d, want %d", proto.name, got, total)
		}
	}
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b)
}

// startPostureNode starts an embedded standalone node over dataDir under the
// given auth.separation_of_duties, runs first boot, and answers it with its
// audit log.
func startPostureNode(t *testing.T, dataDir string, separation, enrollSO bool) (*node.Node, audit.AuditLogger) {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = dataDir
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Auth.SeparationOfDuties = separation
	trail := audit.NewRingBuffer(64)
	opts := []server.ServerOption{server.WithAuditLogger(trail)}
	if enrollSO {
		// The SO PIN store first boot commits the enrolled SO's PIN to,
		// as cmd/qrdbd passes it.
		soPINs, err := auth.NewSOAuthenticator(kvstore.NewMemoryKVStore(), trail, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewSOAuthenticator: %v", err)
		}
		opts = append(opts, server.WithSOAuthenticator(soPINs))
	}
	n, err := node.NewStandaloneNode(context.Background(), cfg, opts)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	svcs := n.Services()
	deps := firstboot.Dependencies{
		Tenants: svcs.Tenant, Users: n.UserService(), Roles: svcs.Role, RoleResolver: svcs.Role,
		Logger: slog.New(slog.DiscardHandler),
	}
	// The SO is optional in both postures; the start that turns strict
	// enrolls one here, and a later strict start carries that enrollment,
	// as a composer reading the consumed pending SO record does.
	if separation {
		if enrollSO {
			postureSO(t, cfg.Auth.EffectiveClusterTrustDomain(), n, &deps)
		}
	}
	result, err := n.FirstBoot(context.Background(), deps)
	if err != nil {
		_ = n.Close()
		t.Fatalf("FirstBoot: %v", err)
	}
	if enrollSO && !result.SOCreated {
		_ = n.Close()
		t.Fatal("FirstBoot did not create the system SO")
	}
	return n, trail
}

// postureSO sets deps to enroll a system SO from a fresh CSR, signed by a
// test CA under trustDomain and bound to the SO's account on n.
func postureSO(t *testing.T, trustDomain string, n *node.Node, deps *firstboot.Dependencies) {
	t.Helper()
	ca, _ := ceremonytest.NewCA(t, "posture-so-ca")
	signer, err := ceremony.NewAdminCSRSigner(ca, trustDomain)
	if err != nil {
		t.Fatalf("NewAdminCSRSigner: %v", err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "officer"}}, key)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := secure.NewSecret(context.Background(), []byte("posture-so-pin"))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	t.Cleanup(pin.Destroy)
	deps.Signer = signer
	deps.Binder = firstboot.UserCertBinder{Users: n.UserService()}
	deps.SO = &firstboot.SOConfig{
		Username: "officer",
		CSRPEM:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}),
		PIN:      pin,
	}
}

// embeddedPostureChanges answers the posture-change events in trail.
func embeddedPostureChanges(t *testing.T, trail audit.AuditLogger) []audit.AuditEvent {
	t.Helper()
	page, err := trail.Query(context.Background(), audit.Filter{Action: wiring.ActionSeparationPostureChange})
	if err != nil {
		t.Fatalf("audit Query: %v", err)
	}
	return page.Events
}

// TestSeparationPosture_EmbeddedRestartFlip: an embedded node restarted over
// its data under the other auth.separation_of_duties setting emits one
// posture-change event naming both postures, its StrictSeparation accessor
// answers the new posture, and a restart under the same setting emits none.
func TestSeparationPosture_EmbeddedRestartFlip(t *testing.T) {
	dataDir := t.TempDir()

	first, trail := startPostureNode(t, dataDir, false, false)
	if first.StrictSeparation() {
		t.Fatal("StrictSeparation() = true under the standard posture")
	}
	if got := len(embeddedPostureChanges(t, trail)); got != 1 {
		t.Fatalf("posture events on first boot = %d, want 1", got)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	flipped, trail := startPostureNode(t, dataDir, true, true)
	if !flipped.StrictSeparation() {
		t.Fatal("StrictSeparation() = false after a restart under strict separation")
	}
	events := embeddedPostureChanges(t, trail)
	if len(events) != 1 {
		t.Fatalf("posture events after the flip = %d, want 1", len(events))
	}
	if prev, next := events[0].Attributes["previous"], events[0].Attributes["posture"]; prev != wiring.PostureStandard || next != wiring.PostureStrict {
		t.Fatalf("posture event = %v -> %v, want %s -> %s", prev, next, wiring.PostureStandard, wiring.PostureStrict)
	}
	if err := flipped.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	same, trail := startPostureNode(t, dataDir, true, false)
	defer func() { _ = same.Close() }()
	if !same.StrictSeparation() {
		t.Fatal("StrictSeparation() = false after an unchanged restart")
	}
	if got := len(embeddedPostureChanges(t, trail)); got != 0 {
		t.Fatalf("posture events after an unchanged restart = %d, want 0", got)
	}
}
