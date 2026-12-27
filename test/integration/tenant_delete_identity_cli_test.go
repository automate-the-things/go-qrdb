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

// tenant_delete_identity_cli_test.go proves `qrdb tenant delete` removes the
// tenant's own users and roles (go-qrdb#1783): no caller pre-cleans them.
// After the delete each user and role is not found from the system admin by
// id, by name and by email, and a new tenant of the same name sees none of
// them. Driven through the CLI on every transport, on a raft node and a
// standalone node, and through the embedded SDK (ruling 1350).
package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// deletedIdentityUserJSON is the slice of a `users` JSON record this file
// asserts on.
type deletedIdentityUserJSON struct {
	ID       uint64 `json:"id,string"`
	Username string `json:"username"`
	Email    string `json:"email"`
}

type deletedIdentityUserListJSON struct {
	Users []deletedIdentityUserJSON `json:"users"`
}

// seededTenantIdentities are the users and roles created in the tenant under
// delete.
type seededTenantIdentities struct {
	users []deletedIdentityUserJSON
	roles []roleCLIJSON
}

func TestTenantDelete_CLI_RemovesUsersAndRoles_PerProtocol(t *testing.T) {
	t.Parallel()
	modes := map[string]func(t *testing.T) *multiProtoNode{
		"raft":       startMultiProtocolNode,
		"standalone": func(t *testing.T) *multiProtoNode { return startStandaloneModeNode(t, "pebble") },
	}
	for mode, start := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			n := start(t)
			for _, proto := range multiProtocols {
				t.Run(proto.name, func(t *testing.T) {
					testTenantDeleteRemovesIdentities(t, n, proto)
				})
			}
		})
	}
}

// seedTenantIdentities creates count roles and count users in tenantID as
// its own admin (conn), named after tenantID.
func seedTenantIdentities(t *testing.T, n *multiProtoNode, proto multiProtocol, conn []string, tenantID string, count int) seededTenantIdentities {
	t.Helper()
	seeded := seededTenantIdentities{}
	for i := 1; i <= count; i++ {
		out, err := runQRDB(t, n.cli, conn, "--output", "json", "roles", "create",
			"--name", fmt.Sprintf("%s-role-%d", tenantID, i), "--permissions", "users:read")
		if err != nil {
			t.Fatalf("[%s] roles create in %s: %v\noutput: %s", proto.name, tenantID, err, out)
		}
		var r roleCLIJSON
		if jerr := json.Unmarshal([]byte(out), &r); jerr != nil || r.ID == "" {
			t.Fatalf("[%s] decode roles create: %v\noutput: %s", proto.name, jerr, out)
		}
		seeded.roles = append(seeded.roles, r)
	}
	for i := 1; i <= count; i++ {
		username := fmt.Sprintf("%s-user-%d", tenantID, i)
		out, err := runQRDB(t, n.cli, conn, "--output", "json", "users", "create",
			"--username", username, "--email", username+"@example.com")
		if err != nil {
			t.Fatalf("[%s] users create in %s: %v\noutput: %s", proto.name, tenantID, err, out)
		}
		var u deletedIdentityUserJSON
		if jerr := json.Unmarshal([]byte(out), &u); jerr != nil || u.ID == 0 {
			t.Fatalf("[%s] decode users create: %v\noutput: %s", proto.name, jerr, out)
		}
		u.Username, u.Email = username, username+"@example.com"
		seeded.users = append(seeded.users, u)
	}
	return seeded
}

func testTenantDeleteRemovesIdentities(t *testing.T, n *multiProtoNode, proto multiProtocol) {
	t.Helper()
	base := fmt.Sprintf("tdi-%s-%d", proto.name, time.Now().UnixNano())
	name := "Identity Teardown " + base
	certPath, keyPath := createTenantWithAdminCert(t, n, proto, base, name, "prefix", false, base+"-admin")
	own := tenantCLIArgsForProto(n, proto, certPath, keyPath)

	// The tenant's own admin creates its roles and users.
	seeded := seedTenantIdentities(t, n, proto, own, base, 2)
	assertTenantSees(t, n, proto, own, base, seeded, true)

	// A second tenant with its own user and role, created BEFORE the delete:
	// the teardown removes the deleted tenant's claims by its per-tenant
	// entries only, so this tenant's identities still resolve by id after it
	// (go-qrdb#1787).
	keep := base + "-keep"
	keepCert, keepKey := createTenantWithAdminCert(t, n, proto, keep, "Identity Survivor "+base, "prefix", false, keep+"-admin")
	keepConn := tenantCLIArgsForProto(n, proto, keepCert, keepKey)
	kept := seedTenantIdentities(t, n, proto, keepConn, keep, 1)
	assertTenantSees(t, n, proto, keepConn, keep, kept, true)

	// The system admin deletes the tenant; nobody pre-cleans its identities.
	if out, err := runCLIProto(t, n, proto, "tenant", "delete", base); err != nil {
		t.Fatalf("[%s] tenant delete %s: %v\noutput: %s", proto.name, base, err, out)
	}
	assertTenantIdentitiesGone(t, n, proto, base, seeded)
	assertTenantSees(t, n, proto, keepConn, keep, kept, true)
	assertClaimHeldBy(t, n, proto, keep, kept)
	if out, err := runCLIProto(t, n, proto, "tenant", "delete", keep); err != nil {
		t.Fatalf("[%s] tenant delete %s: %v\noutput: %s", proto.name, keep, err, out)
	}

	// A deleted id is never reused; a new tenant of the same name inherits
	// none of the deleted tenant's users or roles.
	again := base + "-again"
	againCert, againKey := createTenantWithAdminCert(t, n, proto, again, name, "prefix", false, again+"-admin")
	assertTenantSees(t, n, proto, tenantCLIArgsForProto(n, proto, againCert, againKey), again, seeded, false)
	assertTenantIdentitiesGone(t, n, proto, again, seeded)
	if out, err := runCLIProto(t, n, proto, "tenant", "delete", again); err != nil {
		t.Fatalf("[%s] tenant delete %s: %v\noutput: %s", proto.name, again, err, out)
	}
}

// assertClaimHeldBy proves the survivor's user claim outlived the other
// tenant's teardown. Its own by-id reads cannot: a by-id read whose claim is
// missing falls back to the caller's tenant (tenant.OwningTenant), so they
// pass with the claim gone. Enrolling a factor for a user id is routed by the
// claim instead and refuses a caller in another tenant only while the claim
// names the owner; with the claim gone the system admin's enrollment would be
// routed to its own tenant rather than refused.
func assertClaimHeldBy(t *testing.T, n *multiProtoNode, proto multiProtocol, owner string, seeded seededTenantIdentities) {
	t.Helper()
	for _, u := range seeded.users {
		out, err := runCLIProto(t, n, proto, "--output", "json", "auth", "factor", "add",
			"--user", fmt.Sprintf("%d", u.ID), "--type", "fido2", "--label", "claim-probe",
			"--credential-hex", randomCredentialHex(t))
		if err == nil || !strings.Contains(out, "in tenant "+owner) {
			t.Fatalf("[%s] system admin enrolling a factor for %s's user %d: err=%v, want refused as %s's\noutput: %s",
				proto.name, owner, u.ID, err, owner, out)
		}
	}
}

// assertTenantSees checks, as tenantID's own admin, that each seeded role
// resolves by id and name and each seeded user by id, name and email (want),
// or that none does.
func assertTenantSees(t *testing.T, n *multiProtoNode, proto multiProtocol, conn []string, tenantID string, seeded seededTenantIdentities, want bool) {
	t.Helper()
	check := func(what string, args ...string) {
		t.Helper()
		out, err := runQRDB(t, n.cli, conn, args...)
		if want && err != nil {
			t.Fatalf("[%s] %s in %s: %v, want found\noutput: %s", proto.name, what, tenantID, err, out)
		}
		if !want && (err == nil || !strings.Contains(strings.ToLower(out), "not found")) {
			t.Fatalf("[%s] %s in %s: err=%v, want not found\noutput: %s", proto.name, what, tenantID, err, out)
		}
	}
	for _, r := range seeded.roles {
		check("role "+r.ID+" by id", "roles", "get", r.ID)
		check("role "+r.Name+" by name", "roles", "get-by-name", r.Name)
	}
	for _, u := range seeded.users {
		check(fmt.Sprintf("user %d by id", u.ID), "users", "get", fmt.Sprintf("%d", u.ID))
	}
	// Users have no CLI lookup by name or email; the tenant's user list is
	// that lookup.
	out, err := runQRDB(t, n.cli, conn, "--output", "json", "users", "list")
	if err != nil {
		t.Fatalf("[%s] users list in %s: %v\noutput: %s", proto.name, tenantID, err, out)
	}
	var listed deletedIdentityUserListJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode users list: %v\noutput: %s", proto.name, jerr, out)
	}
	for _, u := range seeded.users {
		byName, byEmail := false, false
		for _, got := range listed.Users {
			byName = byName || got.Username == u.Username
			byEmail = byEmail || strings.EqualFold(got.Email, u.Email)
		}
		if byName != want || byEmail != want {
			t.Fatalf("[%s] user %s (%s) in %s: listed by name=%v by email=%v, want %v", proto.name, u.Username, u.Email, tenantID, byName, byEmail, want)
		}
	}
}

// assertTenantIdentitiesGone checks, as the system admin, that no seeded user
// or role is found by id, or in tenantID by name or email.
func assertTenantIdentitiesGone(t *testing.T, n *multiProtoNode, proto multiProtocol, tenantID string, seeded seededTenantIdentities) {
	t.Helper()
	gone := func(what string, args ...string) {
		t.Helper()
		out, err := runCLIProto(t, n, proto, args...)
		if err == nil || !systemAdminSeesNone(out) {
			t.Fatalf("[%s] %s in %s: err=%v, want not found\noutput: %s", proto.name, what, tenantID, err, out)
		}
	}
	for _, r := range seeded.roles {
		gone("role "+r.ID+" by id", "roles", "get", r.ID)
		gone("role "+r.Name+" by name", "roles", "get-by-name", r.Name, "--tenant-id", tenantID)
	}
	for _, u := range seeded.users {
		gone(fmt.Sprintf("user %d by id", u.ID), "users", "get", fmt.Sprintf("%d", u.ID))
	}
	out, err := runCLIProto(t, n, proto, "--output", "json", "users", "list", "--tenant-id", tenantID)
	if err != nil {
		if !systemAdminSeesNone(out) {
			t.Fatalf("[%s] users list in %s: %v\noutput: %s", proto.name, tenantID, err, out)
		}
		return
	}
	var listed deletedIdentityUserListJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode users list: %v\noutput: %s", proto.name, jerr, out)
	}
	for _, got := range listed.Users {
		for _, u := range seeded.users {
			if got.ID == u.ID || got.Username == u.Username || strings.EqualFold(got.Email, u.Email) {
				t.Fatalf("[%s] user %s (%s) still listed in %s: %+v", proto.name, u.Username, u.Email, tenantID, got)
			}
		}
	}
}

// systemAdminSeesNone reports whether a refused system-admin lookup says the
// identity is not there. A by-name read into another tenant is refused as
// cross-tenant whether or not the identity exists (go-qrdb#1780), so that
// refusal counts too; assertTenantSees is the check from inside the tenant.
func systemAdminSeesNone(out string) bool {
	lower := strings.ToLower(out)
	return strings.Contains(lower, "not found") || strings.Contains(lower, "not permitted")
}

// TestTenantDelete_Embedded_RemovesUsersAndRoles is the embedded transport:
// the same delete through the in-process SDK client of a standalone node,
// with users looked up by id, username and email.
func TestTenantDelete_Embedded_RemovesUsersAndRoles(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	// The system admin below reads the deleted tenant's records across
	// tenants: pin the floor that lets a :cross holder reach them, so the
	// answer comes from the identity stores and not from the isolation gate.
	cfg.Tenant.IsolationPolicy = string(tenant.ClusterIsolationPolicyOperatorAccess)

	// An operator's read of another tenant's identity records is admitted
	// only once it is recorded (operator-access check): the node carries a
	// trail, as every served node does.
	trail := audit.NewRingBuffer(256)
	n, err := node.NewStandaloneNode(context.Background(), cfg, []server.ServerOption{server.WithAuditLogger(trail)})
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	sysCtx := tenant.WithTenantID(context.Background(), tenantid.System)
	svc := n.Services()
	adminRole, err := svc.Role.CreateRole(sysCtx, &role.CreateRoleRequest{
		Name:     "tdi-embedded-admin",
		TenantID: tenantid.System,
		Permissions: []permission.Permission{
			permission.TenantsDelete, permission.TenantsDeleteCross, permission.TenantsRead,
			permission.UsersRead, permission.UsersList, permission.RolesRead,
			// A read naming another tenant needs the :cross grant (#1870);
			// without it the read is refused before any lookup.
			permission.UsersReadCross, permission.RolesReadCross,
			// and, for an operator reading a tenant's identity records, the
			// operator-access grant on that tenant's users and roles.
			permission.UsersReadTenant, permission.RolesReadTenant,
		},
	})
	if err != nil {
		t.Fatalf("CreateRole admin: %v", err)
	}
	adminUser, err := svc.User.CreateUser(sysCtx, &user.CreateUserRequest{
		Username: "tdi-embedded-admin",
		Email:    "tdi-embedded-admin@example.com",
		TenantID: tenantid.System,
		RoleIDs:  []string{adminRole.ID},
	})
	if err != nil {
		t.Fatalf("CreateUser admin: %v", err)
	}
	identity := &auth.Identity{TenantID: tenantid.System, Roles: []string{adminRole.ID}}
	identity.BindUser(adminUser.ID, adminUser.Username)
	adminCtx := auth.WithIdentity(sysCtx, identity)
	client := n.Client()

	const tenantID, tenantName = "tdi-embedded", "Identity Teardown Embedded"
	if _, err := svc.Tenant.CreateTenant(sysCtx, tenantID, tenantName, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	tenantCtx := tenant.WithTenantID(context.Background(), tenantID)
	var roles []*role.Role
	var users []*user.User
	for i := 1; i <= 2; i++ {
		r, err := svc.Role.CreateRole(tenantCtx, &role.CreateRoleRequest{
			Name: fmt.Sprintf("tdi-role-%d", i), TenantID: tenantID,
			Permissions: []permission.Permission{permission.UsersRead},
		})
		if err != nil {
			t.Fatalf("CreateRole %d: %v", i, err)
		}
		roles = append(roles, r)
		u, err := svc.User.CreateUser(tenantCtx, &user.CreateUserRequest{
			Username: fmt.Sprintf("tdi-user-%d", i),
			Email:    fmt.Sprintf("tdi-user-%d@example.com", i),
			TenantID: tenantID,
		})
		if err != nil {
			t.Fatalf("CreateUser %d: %v", i, err)
		}
		users = append(users, u)
	}
	// From inside the tenant, each identity resolves by id, name and email
	// before the delete and none does after it.
	ownView := func(ctx context.Context, tid string, byID, want bool) {
		t.Helper()
		found := func(what string, err error) {
			t.Helper()
			if want && err != nil {
				t.Fatalf("[embedded] %s in %s: %v, want found", what, tid, err)
			}
			// A retired tenant id refuses every read as deleted.
			if !want && (err == nil || !strings.Contains(strings.ToLower(err.Error()), "not found") &&
				!strings.Contains(err.Error(), "was deleted")) {
				t.Fatalf("[embedded] %s in %s: err=%v, want not found", what, tid, err)
			}
		}
		for _, r := range roles {
			if byID {
				_, err := svc.Role.GetRole(ctx, r.ID)
				found("role "+r.ID+" by id", err)
			}
			_, err := svc.Role.GetRoleByName(ctx, tid, r.Name)
			found("role "+r.Name+" by name", err)
		}
		for _, u := range users {
			if byID {
				_, err := svc.User.GetUser(ctx, u.ID)
				found(fmt.Sprintf("user %d by id", u.ID), err)
			}
			_, err := svc.User.GetUserByUsername(ctx, tid, u.Username)
			found("user "+u.Username+" by name", err)
			_, err = svc.User.GetUserByEmail(ctx, tid, u.Email)
			found("user "+u.Email+" by email", err)
		}
	}
	ownView(tenantCtx, tenantID, true, true)

	// A second tenant with its own user and role, created BEFORE the delete:
	// the teardown removes only the deleted tenant's claims, so these still
	// resolve by id after it (go-qrdb#1787).
	const keepID = "tdi-embedded-keep"
	if _, err := svc.Tenant.CreateTenant(sysCtx, keepID, "Identity Survivor Embedded", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant keep: %v", err)
	}
	keepCtx := tenant.WithTenantID(context.Background(), keepID)
	keptRole, err := svc.Role.CreateRole(keepCtx, &role.CreateRoleRequest{
		Name: "tdi-keep-role", TenantID: keepID,
		Permissions: []permission.Permission{permission.UsersRead},
	})
	if err != nil {
		t.Fatalf("CreateRole keep: %v", err)
	}
	keptUser, err := svc.User.CreateUser(keepCtx, &user.CreateUserRequest{
		Username: "tdi-keep-user", Email: "tdi-keep-user@example.com", TenantID: keepID,
	})
	if err != nil {
		t.Fatalf("CreateUser keep: %v", err)
	}
	keepResolves := func(when string) {
		t.Helper()
		if _, err := svc.Role.GetRole(keepCtx, keptRole.ID); err != nil {
			t.Fatalf("[embedded] kept role %s by id %s: %v", keptRole.ID, when, err)
		}
		if _, err := svc.User.GetUser(keepCtx, keptUser.ID); err != nil {
			t.Fatalf("[embedded] kept user %d by id %s: %v", keptUser.ID, when, err)
		}
		// By name in the tenant's own view as well. The system admin is not
		// asked: it reaches no other tenant's record by id (owner ruling
		// 2026-10-01), before the delete or after it.
		if _, err := svc.Role.GetRoleByName(keepCtx, keepID, keptRole.Name); err != nil {
			t.Fatalf("[embedded] kept role %s by name %s: %v", keptRole.Name, when, err)
		}
		if _, err := svc.User.GetUserByUsername(keepCtx, keepID, keptUser.Username); err != nil {
			t.Fatalf("[embedded] kept user %s by name %s: %v", keptUser.Username, when, err)
		}
	}
	keepResolves("before the delete")

	if err := client.Tenants().DeleteTenant(adminCtx, tenantID); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	keepResolves("after the delete")
	// The kept user's claim itself survived: its own by-id reads above pass
	// without it (a missing claim falls back to the caller's tenant), but a
	// factor enrollment for the id from another tenant is refused only while
	// the claim names the owner (go-qrdb#1787).
	var denied *tenant.CrossTenantDeniedError
	if err := svc.UserAuthFactor.Add(sysCtx, keptUser.ID, &auth.AuthFactor{}); !errors.As(err, &denied) || denied.RequestedTenantID != keepID {
		t.Fatalf("[embedded] system enrollment for kept user %d after the delete: %v, want refused as %s's", keptUser.ID, err, keepID)
	}

	notFound := func(what string, err error) {
		t.Helper()
		if err == nil || !systemAdminSeesNone(err.Error()) {
			t.Fatalf("[embedded] %s after delete: err=%v, want not found", what, err)
		}
	}
	check := func(inTenant string, byID bool) {
		t.Helper()
		for _, r := range roles {
			if byID {
				_, err := client.Roles().GetRole(adminCtx, r.ID)
				notFound("role "+r.ID+" by id", err)
			}
			_, err := client.Roles().GetRoleByName(adminCtx, &transport.GetRoleByNameRequest{TenantID: inTenant, Name: r.Name})
			notFound("role "+r.Name+" by name in "+inTenant, err)
		}
		for _, u := range users {
			if byID {
				_, err := client.Users().GetUser(adminCtx, u.ID)
				notFound(fmt.Sprintf("user %d by id", u.ID), err)
			}
			_, err := client.Users().GetUserByUsername(adminCtx, inTenant, u.Username)
			notFound("user "+u.Username+" by name in "+inTenant, err)
			_, err = client.Users().GetUserByEmail(adminCtx, inTenant, u.Email)
			notFound("user "+u.Email+" by email in "+inTenant, err)
		}
	}
	check(tenantID, true)
	ownView(tenantCtx, tenantID, true, false)

	again := tenantID + "-again"
	if _, err := svc.Tenant.CreateTenant(sysCtx, again, tenantName, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("re-CreateTenant: %v", err)
	}
	check(again, false)
	ownView(tenant.WithTenantID(context.Background(), again), again, false, false)
}
