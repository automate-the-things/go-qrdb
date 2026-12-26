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

package conformance

import (
	"context"
	"crypto/tls"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The role read-back matrix (docs/SPEC.md role-attributes): every settable
// field of a role reads back as it was written, on every transport.
//
// The expected role is built from the requests by reflection and the whole
// role is compared, so a field added to a request and dropped by any client or
// server fails here. TestRoleFields_EverySettableFieldIsCovered refuses a new
// request field that these requests give no value.

// roleFieldsCreate sets every field of a create. The texts hold what a
// transport might trim, fold, split or escape.
func roleFieldsCreate(name string) *transport.CreateRoleRequest {
	return &transport.CreateRoleRequest{
		ID:          "7d0c4c0e-2f7b-4c57-9a55-3f1f0f6f2808",
		Name:        name,
		TenantID:    tenantid.System,
		Permissions: []string{"roles:read", "users:read"},
		Attributes:  map[string]string{"Cost Center": " 42 ", "région": "a,b=c", "unset": ""},
		DisplayName: "  Résumé \"Reader\"  ",
		Description: "First line.\n\tSecond <line> & more. ",
		Metadata:    map[string]string{"managed-by": "Go-QuicBaaS", "team.x_1": "{}"},
	}
}

// roleFieldsUpdate changes every field an update can set, each to a value
// that shares no map key with the create, so a merged map is seen.
func roleFieldsUpdate(id, name string) *transport.UpdateRoleRequest {
	displayName, description := "Écrivain", "Replaced."
	return &transport.UpdateRoleRequest{
		ID:          id,
		Name:        name,
		Permissions: []string{"roles:list"},
		Attributes:  map[string]string{"zone": "eu"},
		DisplayName: &displayName,
		Description: &description,
		Metadata:    map[string]string{"owner": "ops"},
	}
}

// roleFieldsClears holds, for each clearable field, an update naming only that
// field with its empty value.
func roleFieldsClears(id string) map[string]*transport.UpdateRoleRequest {
	empty := ""
	return map[string]*transport.UpdateRoleRequest{
		"Attributes":  {ID: id, Attributes: map[string]string{}},
		"DisplayName": {ID: id, DisplayName: &empty},
		"Description": {ID: id, Description: &empty},
		"Metadata":    {ID: id, Metadata: map[string]string{}},
	}
}

// applyRoleRequest writes onto want every field req names, by field name: a
// nil field, an empty plain string and an empty list are not named, and an
// empty map or a pointer to an empty string clears.
func applyRoleRequest(t *testing.T, want *transport.Role, req any) {
	t.Helper()
	src := reflect.ValueOf(req).Elem()
	dst := reflect.ValueOf(want).Elem()
	for i := range src.NumField() {
		name, v := src.Type().Field(i).Name, src.Field(i)
		if v.IsZero() {
			continue
		}
		if v.Kind() == reflect.Pointer {
			v = v.Elem()
		}
		if v.Kind() == reflect.Map && v.Len() == 0 {
			v = reflect.Zero(v.Type())
		}
		f := dst.FieldByName(name)
		if !f.IsValid() {
			t.Fatalf("%s.%s has no counterpart on transport.Role: no read can return it", src.Type().Name(), name)
		}
		f.Set(v)
	}
}

// comparableRole returns r with its times, which the server writes, checked
// and removed.
func comparableRole(t *testing.T, r *transport.Role) transport.Role {
	t.Helper()
	if r == nil {
		t.Fatal("the read returned no role")
	}
	for field, v := range map[string]string{"CreatedAt": r.CreatedAt, "UpdatedAt": r.UpdatedAt} {
		if at, err := time.Parse(time.RFC3339, v); err != nil || at.IsZero() {
			t.Errorf("%s = %q, want the time of the write", field, v)
		}
	}
	out := *r
	out.CreatedAt, out.UpdatedAt = "", ""
	return out
}

func assertRole(t *testing.T, step string, got *transport.Role, want transport.Role) {
	t.Helper()
	g, w := reflect.ValueOf(comparableRole(t, got)), reflect.ValueOf(want)
	for i := range w.NumField() {
		if !reflect.DeepEqual(g.Field(i).Interface(), w.Field(i).Interface()) {
			t.Errorf("%s: %s = %#v, want %#v", step, w.Type().Field(i).Name, g.Field(i).Interface(), w.Field(i).Interface())
		}
	}
}

// assertRoleReads compares the role with want on each of the three reads.
func assertRoleReads(t *testing.T, ctx context.Context, roles transport.RoleClient, step string, want transport.Role) {
	t.Helper()
	got, err := roles.GetRole(ctx, want.ID)
	if err != nil {
		t.Fatalf("%s: GetRole: %v", step, err)
	}
	assertRole(t, step+": GetRole", got, want)

	got, err = roles.GetRoleByName(ctx, &transport.GetRoleByNameRequest{TenantID: want.TenantID, Name: want.Name})
	if err != nil {
		t.Fatalf("%s: GetRoleByName: %v", step, err)
	}
	assertRole(t, step+": GetRoleByName", got, want)

	listed, err := roles.ListRoles(ctx, &transport.ListRolesRequest{TenantID: want.TenantID, PageSize: 200})
	if err != nil {
		t.Fatalf("%s: ListRoles: %v", step, err)
	}
	for _, r := range listed.Roles {
		if r.ID == want.ID {
			assertRole(t, step+": ListRoles", r, want)
			return
		}
	}
	t.Errorf("%s: ListRoles does not hold the role %s", step, want.ID)
}

func TestRoleFields_RoundTripOnEveryTransport(t *testing.T) {
	forEachPostureAndTransport(t, func(t *testing.T, configure func(*qrdbconfig.Config), tk transportKind) {
		c := bootOfficerCell(t, configure, tk)
		ctx, roles := c.ctx(t, tk), c.roles[tk]

		create := roleFieldsCreate("role-fields")
		var want transport.Role
		applyRoleRequest(t, &want, create)
		got, err := roles.CreateRole(ctx, create)
		if err != nil {
			t.Fatalf("CreateRole: %v", err)
		}
		assertRole(t, "create", got, want)
		assertRoleReads(t, ctx, roles, "create", want)

		update := func(step string, req *transport.UpdateRoleRequest) {
			t.Helper()
			applyRoleRequest(t, &want, req)
			got, err := roles.UpdateRole(ctx, req)
			if err != nil {
				t.Fatalf("%s: UpdateRole: %v", step, err)
			}
			assertRole(t, step, got, want)
			assertRoleReads(t, ctx, roles, step, want)
		}

		// An update that names one other field leaves the four alone.
		update("leave alone", &transport.UpdateRoleRequest{ID: want.ID, Name: "role-fields-renamed"})
		update("replace", roleFieldsUpdate(want.ID, "role-fields-replaced"))
		// Each is cleared by itself, beside the others that stay.
		for name, req := range roleFieldsClears(want.ID) {
			update("clear "+name, req)
		}
	})
}

// rolePostures holds, by name, what each separation-of-duties posture sets. A
// FIPS build is strict in both.
var rolePostures = map[string]func(*qrdbconfig.Config){
	"standard": func(*qrdbconfig.Config) {},
	"strict":   strictSeparation,
}

// forEachPostureAndTransport runs test in each posture on every transport.
func forEachPostureAndTransport(t *testing.T, test func(*testing.T, func(*qrdbconfig.Config), transportKind)) {
	t.Helper()
	for posture, configure := range rolePostures {
		for _, tk := range userNotFoundTransports {
			t.Run(posture+"/"+string(tk), func(t *testing.T) { test(t, configure, tk) })
		}
	}
}

// TestRoleFields_EverySettableFieldIsCovered fails when a field is added to a
// role request, or to the role, and the round trip above gives it no value.
func TestRoleFields_EverySettableFieldIsCovered(t *testing.T) {
	create, update := roleFieldsCreate("a"), roleFieldsUpdate("id", "b")
	for _, req := range []any{create, update} {
		v := reflect.ValueOf(req).Elem()
		for i := range v.NumField() {
			if v.Field(i).IsZero() {
				t.Errorf("%s.%s has no value in the round trip", v.Type().Name(), v.Type().Field(i).Name)
			}
		}
	}

	var created, updated transport.Role
	applyRoleRequest(t, &created, create)
	updated = created
	applyRoleRequest(t, &updated, update)

	// What an update may not set, and what the server alone writes.
	fixed := map[string]bool{"ID": true, "TenantID": true}
	derived := map[string]bool{"System": true, "CreatedAt": true, "UpdatedAt": true, "RetiredPermissions": true}
	clears := roleFieldsClears("id")
	c, u := reflect.ValueOf(created), reflect.ValueOf(updated)
	for i := range c.NumField() {
		name := c.Type().Field(i).Name
		if derived[name] {
			continue
		}
		if c.Field(i).IsZero() {
			t.Errorf("transport.Role.%s is neither set by a create nor listed as derived", name)
		}
		if !fixed[name] && reflect.DeepEqual(c.Field(i).Interface(), u.Field(i).Interface()) {
			t.Errorf("the update leaves transport.Role.%s as the create wrote it", name)
		}
	}

	// A field of the update that is a map or a pointer can be cleared.
	ut := reflect.TypeFor[transport.UpdateRoleRequest]()
	for i := range ut.NumField() {
		f := ut.Field(i)
		if k := f.Type.Kind(); k != reflect.Map && k != reflect.Pointer {
			continue
		}
		req, ok := clears[f.Name]
		if !ok {
			t.Errorf("no update clears %s", f.Name)
			continue
		}
		if reflect.ValueOf(req).Elem().FieldByName(f.Name).IsZero() {
			t.Errorf("the update that clears %s does not name it", f.Name)
		}
	}
}

// TestRoleFields_WrittenOnOneReadOnEveryOther writes a role through each
// client of one node and reads it through all six.
func TestRoleFields_WrittenOnOneReadOnEveryOther(t *testing.T) {
	for posture, configure := range rolePostures {
		t.Run(posture, func(t *testing.T) {
			c := bootOfficerCell(t, configure, userNotFoundTransports...)
			for _, writer := range userNotFoundTransports {
				t.Run(string(writer), func(t *testing.T) {
					create := roleFieldsCreate("written-on-" + string(writer))
					create.ID = "" // one role for each writer
					var want transport.Role
					applyRoleRequest(t, &want, create)
					got, err := c.roles[writer].CreateRole(c.ctx(t, writer), create)
					if err != nil {
						t.Fatalf("CreateRole: %v", err)
					}
					want.ID = got.ID
					for _, reader := range userNotFoundTransports {
						assertRoleReads(t, c.ctx(t, reader), c.roles[reader], "created, read on "+string(reader), want)
					}

					update := roleFieldsUpdate(want.ID, "updated-on-"+string(writer))
					applyRoleRequest(t, &want, update)
					if _, err := c.roles[writer].UpdateRole(c.ctx(t, writer), update); err != nil {
						t.Fatalf("UpdateRole: %v", err)
					}
					for _, reader := range userNotFoundTransports {
						assertRoleReads(t, c.ctx(t, reader), c.roles[reader], "updated, read on "+string(reader), want)
					}
				})
			}
		})
	}
}

// officerCell is one node and, for each of its transports, a role client that
// acts as a security officer of the system tenant: under strict separation of
// duties only an officer creates a role.
type officerCell struct {
	roles   map[transportKind]transport.RoleClient
	roleIDs []string // what the officer holds
}

// ctx returns a bounded context to call tk with. A remote client is known by
// its certificate; the embedded one authenticates nobody, so its context
// carries the officer.
func (c officerCell) ctx(t *testing.T, tk transportKind) context.Context {
	t.Helper()
	ctx := boundedCtx(t)
	if tk == embeddedTransport {
		ctx = tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
			Subject:  "conformance-embedded",
			TenantID: tenantid.System,
			Roles:    c.roleIDs,
		}), tenantid.System)
	}
	return ctx
}

// bootOfficerCell boots one node, changed by configure, with a listener for
// each of kinds, and enrols the client certificate as a security officer.
func bootOfficerCell(t *testing.T, configure func(*qrdbconfig.Config), kinds ...transportKind) officerCell {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Server.Host = "127.0.0.1"
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	// REST and gRPC are on by default, each on a fixed port.
	cfg.Protocols.REST, cfg.Protocols.GRPC = false, false
	for _, tk := range kinds {
		switch tk {
		case restTransport:
			cfg.Protocols.REST, cfg.Server.AdminPort = true, freeTCPPort(t)
		case grpcTransport:
			cfg.Protocols.GRPC, cfg.Server.GRPCPort = true, freeTCPPort(t)
		case quicTransport:
			cfg.Protocols.QUIC, cfg.Server.QUICPort = true, freeUDPPort(t)
		case unixTransport:
			cfg.Protocols.Unix, cfg.Unix.SocketPath = true, unixSocketPath(t)
		case mcpTransport:
			cfg.Protocols.MCP, cfg.MCP.Port = true, freeTCPPort(t)
		}
	}
	configure(cfg)

	ca, clientKP, serverOpts := remoteServerTLS(t, tenantid.System)
	n, err := node.NewStandaloneNode(context.Background(), cfg, serverOpts)
	if err != nil {
		t.Fatalf("boot: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	roleID, userID := seedIdentityFixtures(t, n, permission.RolesUpdate)
	if _, err := n.Services().Role.ReconcileBuiltInRoles(boundedCtx(t), tenantid.System); err != nil {
		t.Fatalf("write the built-in roles: %v", err)
	}
	roleIDs := []string{roleID, role.SystemRoleID(tenantid.System, role.RoleNameSO)}
	if _, err := n.Services().User.UpdateUser(boundedCtx(t), &user.UpdateUserRequest{ID: userID, RoleIDs: roleIDs}); err != nil {
		t.Fatalf("make the caller a security officer: %v", err)
	}
	enrollMatrixCert(t, n, tenantid.System, clientKP)

	clientCert, err := clientKP.TLSCertificate()
	if err != nil {
		t.Fatalf("client TLS cert: %v", err)
	}
	clients := make(map[transportKind]transport.RoleClient, len(kinds))
	for _, tk := range kinds {
		if !tk.remote() {
			clients[tk] = n.Client().Roles()
			continue
		}
		client, err := sdk.NewClient(tk.dial(t, n, &tls.Config{
			Certificates: []tls.Certificate{clientCert},
			RootCAs:      ca.Pool,
			ServerName:   "127.0.0.1",
			MinVersion:   tls.VersionTLS13,
		}))
		if err != nil {
			t.Fatalf("new %s client: %v", tk, err)
		}
		t.Cleanup(func() { _ = client.Close() })
		if err := client.Connect(boundedCtx(t)); err != nil {
			t.Fatalf("%s connect: %v", tk, err)
		}
		clients[tk] = client.Roles()
	}
	return officerCell{roles: clients, roleIDs: roleIDs}
}
