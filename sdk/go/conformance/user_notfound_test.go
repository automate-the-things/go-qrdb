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
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The user-not-found conformance matrix (go-qrdb#289).
//
// One condition — "this user does not exist" — reached six ways, and before
// #289 it produced four different Go types. Measured on dev/main across 11
// methods and 6 transports:
//
//	embedded  *user.UserNotFoundError
//	REST      *transport.UserNotFoundError on reads, a bare 404 on writes
//	gRPC      *transport.KeyNotFoundError
//	unix      *transport.KeyNotFoundError
//	QUIC      *transport.RequestError
//	MCP       *transport.KeyNotFoundError, by substring-matching "not found"
//
// errors.As against transport.UserNotFoundError matched 4 of 66 cells, so a
// consumer's absence check worked over REST and silently failed everywhere
// else. This suite is what makes that unrepeatable: it asserts the exact
// classification of EVERY cell, including the two transports #289 did not fix.
//
// Pinning the unfixed cells is the point, not an oversight. A suite covering
// only the four repaired transports would read as "the SDK is uniform" while
// two thirds of a consumer's deployments behaved differently — a worse state
// than the measured inconsistency, because it would be invisible. When the
// QUIC wire status and the MCP not-found code land, the quic and mcp rows flip
// to typed and this file is where that is stated.
//
// # EVERY ROW HAS NOW FLIPPED (go-qrdb#437, then go-qrdb#438)
//
// go-qrdb#437 gave the QUIC wire a status vocabulary: pkg/api/quic/wire
// declared six statuses and now declares seventeen, one per gRPC status code,
// so a missing user reaches that wire as wire.StatusNotFound instead of the
// generic StatusError. Five of the six transports typed the condition after it.
//
// go-qrdb#438 closed the sixth. MCP had no error code AT ALL — a tool failure
// reached the client as prose, and this transport classified four of these
// cells by strings.Contains(msg, "not found"), which is why they passed while
// being recorded here as opaque. pkg/api/mcp/wire now declares seventeen
// JSON-RPC codes, again one per gRPC status code, carried in the tool result's
// structured content; the substring test is deleted, and the SDK's
// mapUserNotFound reconstitutes transport.UserNotFoundError from the id the
// CALLER asked for, never from the server's message — the same mapper, with
// the same guarantee, as gRPC's and QUIC's.
//
// Nothing in the assertion was relaxed to get there, at either step.
// wantClassByTransport is the only edit both times: the machinery below is
// untouched, and flipping a row to typed makes this suite STRICTER rather than
// looser, because the ID / Lookup checks that sit under
// `if want != typedNotFound { return }` start running for those cells — nine
// per transport, fifty-four in all now that no row is excused.
//
// The negative test at the bottom is what stops this being a lowered bar. It
// asserts that a MISSING ROLE is still not classified as a missing user on any
// transport, including this one, and it would have gone red the moment MCP's
// deleted substring match came back.

// notFoundClass is what a cell is required to do with a missing user.
type notFoundClass int

const (
	// typedNotFound: errors.As resolves *transport.UserNotFoundError, which is
	// the predicate the SDK promises and sdk.UserNotFoundError aliases.
	typedNotFound notFoundClass = iota

	// opaqueNotFound: the transport reports a failure that a consumer CANNOT
	// classify as absence without reading the message text. This is a recorded
	// gap, never an acceptable resting state — see the per-cell reasons below.
	opaqueNotFound
)

func (c notFoundClass) String() string {
	if c == typedNotFound {
		return "typed"
	}
	return "opaque"
}

// userNotFoundTransports is the transport axis. It is every transport the SDK
// ships, including the two that cannot yet carry the type — enumerating them
// is what keeps the gap visible.
var userNotFoundTransports = []transportKind{
	embeddedTransport,
	restTransport,
	grpcTransport,
	unixTransport,
	quicTransport,
	mcpTransport,
}

// wantClassByTransport says what each transport must do with a missing user on
// the single-subject user methods.
//
// A single-subject method is one whose not-found can mean exactly one thing.
// That is what makes the mapping honest: the client reconstitutes the error
// from the id or key IT asked for, and never from the server's message.
//
// Every transport is listed even though every transport now answers the same
// thing. A map with six identical values reads as redundant right up to the
// day a seventh transport is added, and then it is the difference between that
// transport DECLARING it types the condition and being credited with it by a
// default branch. The gap this file exists to keep visible was exactly that
// shape: a suite covering only the transports someone had fixed.
var wantClassByTransport = map[transportKind]notFoundClass{
	embeddedTransport: typedNotFound,
	restTransport:     typedNotFound,
	grpcTransport:     typedNotFound,
	unixTransport:     typedNotFound,
	quicTransport:     typedNotFound,
	mcpTransport:      typedNotFound,
}

// wantClass reads the expectation for one transport, failing loudly rather
// than defaulting when a transport has none.
func wantClass(t *testing.T, tk transportKind) notFoundClass {
	t.Helper()
	want, ok := wantClassByTransport[tk]
	if !ok {
		t.Fatalf("%s is on the transport axis with no expected classification. "+
			"Say what it does with a missing user; do not let it inherit one", tk)
	}
	return want
}

// userNotFoundCall is one method exercised against a user that does not exist.
type userNotFoundCall struct {
	name string

	// wantID is the numeric id the typed error must carry, or 0 when the
	// lookup was by a non-numeric key and Lookup carries the descriptor.
	wantID uint64

	call func(ctx context.Context, c userClients) error
}

// missingUserID is an id no cell ever creates.
const missingUserID uint64 = 999999

// singleSubjectCalls are the methods whose not-found can only mean the user.
//
// AssignRole and UnassignRole are deliberately absent and are covered by
// TestUserNotFound_AmbiguousMethods instead: measured on every remote
// transport, a missing user and a missing role produce the SAME status and
// differ only in message text, so typing them at the client would reintroduce
// exactly the substring classification this suite exists to forbid.
var singleSubjectCalls = []userNotFoundCall{
	{"GetUser", missingUserID, func(ctx context.Context, c userClients) error {
		_, err := c.users.GetUser(ctx, missingUserID)
		return err
	}},
	{"GetUserByUsername", 0, func(ctx context.Context, c userClients) error {
		_, err := c.users.GetUserByUsername(ctx, tenantid.System, "nope-nobody")
		return err
	}},
	{"GetUserByEmail", 0, func(ctx context.Context, c userClients) error {
		_, err := c.users.GetUserByEmail(ctx, tenantid.System, "nobody@example.com")
		return err
	}},
	{"GetUserByCertThumbprint", 0, func(ctx context.Context, c userClients) error {
		_, err := c.users.GetUserByCertThumbprint(ctx, "deadbeef")
		return err
	}},
	{"AddCertBinding", missingUserID, func(ctx context.Context, c userClients) error {
		// A syntactically valid SPKI thumbprint: an invalid one is rejected by
		// validation BEFORE the user lookup, and the cell would then assert
		// nothing about not-found at all.
		_, err := c.users.AddCertBinding(ctx, missingUserID, validThumbprint, 0)
		return err
	}},
	{"RemoveCertBinding", missingUserID, func(ctx context.Context, c userClients) error {
		// The USER is missing, so this cell is unambiguous: the withdrawal
		// never reaches the binding set. (A withdrawal naming a binding a
		// REAL user does not hold is also a not-found and differs only in the
		// server's message — see the note on singleSubjectCalls above; it is
		// not a separate classification.)
		_, err := c.users.RemoveCertBinding(ctx, missingUserID, validThumbprint)
		return err
	}},
	{"UpdateUser", missingUserID, func(ctx context.Context, c userClients) error {
		_, err := c.users.UpdateUser(ctx, &transport.UpdateUserRequest{ID: missingUserID})
		return err
	}},
	{"EnableUser", missingUserID, func(ctx context.Context, c userClients) error {
		return c.users.EnableUser(ctx, missingUserID)
	}},
	{"DisableUser", missingUserID, func(ctx context.Context, c userClients) error {
		return c.users.DisableUser(ctx, missingUserID)
	}},
	{"DeleteUser", missingUserID, func(ctx context.Context, c userClients) error {
		return c.users.DeleteUser(ctx, missingUserID)
	}},
}

// validThumbprint is a well-formed base64url SHA-256 SPKI thumbprint bound to
// nothing.
const validThumbprint = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

// TestUserNotFound_Matrix walks every transport against every single-subject
// user method and asserts the classification each one is required to produce.
func TestUserNotFound_Matrix(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			want := wantClass(t, tk)
			c := bootUserCell(t, tk)
			for _, call := range singleSubjectCalls {
				t.Run(call.name, func(t *testing.T) {
					err := call.call(c.callerCtx(t, tk), c)
					if err == nil {
						t.Fatalf("%s/%s: a lookup of a user that does not exist returned no error", tk, call.name)
					}

					var unf *transport.UserNotFoundError
					got := opaqueNotFound
					if errors.As(err, &unf) {
						got = typedNotFound
					}
					if got != want {
						t.Fatalf("%s/%s: classified %s, want %s (err %T: %v)",
							tk, call.name, got, want, err, err)
					}
					if want != typedNotFound {
						return
					}

					// The typed error must also carry WHICH user was missing.
					// A type that matches but names nothing pushes the caller
					// straight back to the message text.
					if call.wantID != 0 {
						if unf.ID != call.wantID {
							t.Errorf("%s/%s: ID = %d, want %d", tk, call.name, unf.ID, call.wantID)
						}
						return
					}
					if unf.Lookup == "" {
						t.Errorf("%s/%s: a non-id lookup left Lookup empty, so the error names no key",
							tk, call.name)
					}
				})
			}
		})
	}
}

// TestUserNotFound_AmbiguousMethods pins that AssignRole and UnassignRole are
// NOT typed on any REMOTE transport, and says why — and that they ARE typed
// in-process, which is the same fact seen from the side that has it.
//
// This is not a lowered bar. Measured on every remote transport, assigning a
// role fails with the identical status whether the USER or the ROLE is
// missing — 404 over REST, codes.NotFound over gRPC and unix,
// wire.StatusNotFound over QUIC, a tool error over MCP — and the two are
// separable only by reading the message. A client that mapped that status to
// UserNotFoundError would report a missing ROLE as a missing USER, which is the
// same class of defect as the substring matching, arrived at from the other
// direction.
//
// Neither go-qrdb#437 nor go-qrdb#438 changed this, and neither was expected
// to. They gave the QUIC wire and the MCP transport a not-found code, which is
// why those cells in the matrix above flipped; neither gave any transport a
// way to say WHICH subject is missing, which is what these two methods would
// need. pkg/api/quic maps *role.RoleNotFoundError and a missing user to the
// SAME wire.StatusNotFound on purpose, matching gRPC and REST, and MCP renders
// that same classification as wire.CodeNotFound for both. Those clauses carry
// comments pointing here.
//
// The information exists at the server: the role service returns the user
// store's not-found for a missing user and *role.RoleNotFoundError for a
// missing role. It is the wire that loses it, and closing that would mean
// carrying a subject alongside the status — a larger protocol change than a
// status vocabulary, and one no consumer has asked for. The embedded transport
// has no wire to lose it on, and since go-qrdb#343 the user store's not-found
// IS transport.UserNotFoundError, so in-process the missing-user case is
// correctly typed — asserted positively below, with
// TestUserNotFound_MissingRoleIsNotAMissingUser proving the missing-role
// case is not.
func TestUserNotFound_AmbiguousMethods(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootUserCell(t, tk)
			ctx := boundedCtx(t)

			for _, tc := range []struct {
				name string
				err  error
			}{
				{"AssignRole", c.roles.AssignRole(ctx, missingUserID, c.roleID)},
				{"UnassignRole", c.roles.UnassignRole(ctx, missingUserID, c.roleID)},
			} {
				if tc.err == nil {
					t.Fatalf("%s/%s: a missing user returned no error", tk, tc.name)
				}
				var unf *transport.UserNotFoundError
				typed := errors.As(tc.err, &unf)
				if tk == embeddedTransport {
					if !typed {
						t.Fatalf("%s/%s: in-process, a missing user must be a typed "+
							"user-not-found — the service returns transport.UserNotFoundError "+
							"and nothing between it and the caller can lose that (go-qrdb#343); "+
							"got %T: %v", tk, tc.name, tc.err, tc.err)
					}
					if unf.ID != missingUserID {
						t.Errorf("%s/%s: ID = %d, want %d", tk, tc.name, unf.ID, missingUserID)
					}
					continue
				}
				if typed {
					t.Fatalf("%s/%s: classified as a typed user-not-found. If that is now "+
						"correct, the server must distinguish a missing user from a missing "+
						"role on the wire — see this test's comment before relaxing it",
						tk, tc.name)
				}
			}
		})
	}
}

// TestUserNotFound_MissingRoleIsNotAMissingUser is the negative that matters.
//
// It assigns a REAL user a role that does not exist. The server's message
// contains "not found", the status is the same one a missing user produces —
// wire.StatusNotFound on QUIC since go-qrdb#437 and wire.CodeNotFound on MCP
// since go-qrdb#438, deliberately shared with the missing-user case — and the
// correct answer is still "this is not a user-not-found". Any client that
// reintroduces substring classification on the user path — the shape
// go-qrdb#286 was asked to stop using, and the shape the MCP transport carried
// at transport.go's isNotFoundError until #438 deleted it — fails here.
//
// This is the assertion that makes the whole file worth running: the matrix
// above proves the predicate FIRES when it should, and only this proves it
// does not fire when it should not.
func TestUserNotFound_MissingRoleIsNotAMissingUser(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootUserCell(t, tk)

			err := c.roles.AssignRole(c.callerCtx(t, tk), c.realUserID, "no-such-role")
			if err == nil {
				t.Fatalf("%s: assigning a role that does not exist succeeded", tk)
			}
			if !strings.Contains(strings.ToLower(err.Error()), "not found") {
				t.Fatalf("%s: this cell only tests what it is meant to when the message "+
					"contains \"not found\"; got %q", tk, err)
			}

			var unf *transport.UserNotFoundError
			if errors.As(err, &unf) {
				t.Fatalf("%s: a MISSING ROLE was classified as a missing USER (%v). "+
					"A not-found predicate that keys on message text reports absence of "+
					"the wrong subject — that is fail-open classification, not a fix", tk, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Bring-up
// ---------------------------------------------------------------------------

// userClients is the identity surface under test, however it was reached.
type userClients struct {
	users transport.UserClient
	roles transport.RoleClient

	// roleID names a role that EXISTS, so an AssignRole against a missing user
	// fails for the user rather than for the role.
	roleID string

	// realUserID names a user that EXISTS, for the inverse case.
	realUserID uint64

	// tenants is the tenant surface over the same transport, and node the
	// node behind it, for suites that act on tenants rather than users.
	tenants transport.TenantClient
	node    *node.Node

	// store is the node's own user service, behind every transport. It is for
	// arranging state no transport can write -- a binding whose expiry has
	// passed, which enrolment refuses -- never for the calls under test.
	store user.UserServicer

	// rawRoles is the SAME in-process domain role.RoleServicer the server
	// under test resolves role references against. It exists to seed a REAL
	// role in an arbitrary tenant (e.g. one a RoleBinding names) so a
	// conformance test exercising go-qrdb#192 item 3's role-existence
	// validation is not refused by the very check it is trying to get past.
	rawRoles role.RoleServicer

	// rawUserAuthFactors is the SAME in-process service.UserAuthFactorServicer
	// the server under test derives Factors metadata and MFA state FROM at
	// read time (pkg/user.FactorLister). Enrollment has exactly one source of
	// truth -- this service -- and no wire request populates it on any
	// transport, so seeding a real enrollment for a conformance test goes
	// through here, the same way store seeds the identity fixtures no
	// transport's own client can create.
	rawUserAuthFactors service.UserAuthFactorServicer
}

// callerCtx returns a bounded context to call this cell with. The five remote
// cells authenticate by their client certificate, which resolves to the
// "matrix" identity seedIdentityFixtures grants c.roleID. The embedded
// transport authenticates nothing on its own, but sdk/go/node hands it the
// same AuthMiddleware the remote cells enforce with, so its context carries
// an identity holding the same role -- paired with tenant.WithTenantID, the
// same convention sdk/go/transport/embedded's own authz tests encode
// (identityCtx, ctxFor), since AuthMiddleware.ResolveTarget's self-target
// default reads tenant.FromContext rather than the identity.
func (c userClients) callerCtx(t *testing.T, tk transportKind) context.Context {
	t.Helper()
	ctx := boundedCtx(t)
	if tk == embeddedTransport {
		ctx = tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
			Subject:  "conformance-embedded",
			TenantID: tenantid.System,
			Roles:    []string{c.roleID},
		}), tenantid.System)
	}
	return ctx
}

// bootUserCell brings up a standalone node carrying exactly one listener and
// returns clients reaching it over the given transport.
//
// Standalone/memory throughout: the axis under test is the TRANSPORT, and a
// missing user is missing identically on every backend and in every deployment
// mode. Booting the engine and mode axes here would multiply the runtime
// without varying anything the assertions read.
func bootUserCell(t *testing.T, tk transportKind) userClients {
	t.Helper()
	return bootCell(t, tk)
}

// bootCell is bootUserCell with extra permissions granted to the acting
// identity, for suites that exercise a surface beyond identity.
func bootCell(t *testing.T, tk transportKind, extraPerms ...permission.Permission) userClients {
	t.Helper()
	return bootSeededCell(t, tk, func(*node.Node) {}, extraPerms...)
}

// bootSeededCell is bootCell with seed run on the node before the client
// enrols and connects: the place to replace a service, since every request
// the server handles reads the enrolment written after it.
func bootSeededCell(t *testing.T, tk transportKind, seed func(*node.Node), extraPerms ...permission.Permission) userClients {
	t.Helper()
	var (
		roleID     string
		realUserID uint64
		booted     *node.Node
	)
	c := bootAuthorizedCell(t, tk, func(n *node.Node) {
		booted = n
		seed(n)
		roleID, realUserID = seedIdentityFixtures(t, n, extraPerms...)
	})
	return userClients{
		users:              c.Users(),
		roles:              c.Roles(),
		roleID:             roleID,
		realUserID:         realUserID,
		tenants:            c.Tenants(),
		node:               booted,
		store:              booted.Services().User,
		rawRoles:           booted.Services().Role,
		rawUserAuthFactors: booted.Services().UserAuthFactor,
	}
}

// bootAuthorizedCell brings up a standalone node carrying exactly one
// listener, runs seed against it (which grants the "matrix" identity the
// remote cells authenticate as), and returns an SDK client reaching it over
// the given transport — the node's own in-process client for the embedded
// cell.
func bootAuthorizedCell(t *testing.T, tk transportKind, seed func(*node.Node)) *sdk.Client {
	t.Helper()
	return bootCellAs(t, tk, tenantid.System, nil, seed)
}

// bootCellAs is bootAuthorizedCell for a remote identity in callerTenant: the
// client certificate the remote cells present is issued to "matrix" in that
// tenant. extraOpts are appended to the node's server options, which is how a
// cell composes an audit logger.
func bootCellAs(t *testing.T, tk transportKind, callerTenant string, extraOpts []server.ServerOption, seed func(*node.Node)) *sdk.Client {
	t.Helper()
	return bootConfiguredCell(t, tk, callerTenant, extraOpts, seed, standaloneCellConfig(t, tk),
		func(cfg *qrdbconfig.Config, opts []server.ServerOption) (*node.Node, error) {
			return node.NewStandaloneNode(context.Background(), cfg, opts)
		})
}

// bootRaftCellAs is bootCellAs on a raft group of one, for the verbs a
// standalone node refuses.
func bootRaftCellAs(t *testing.T, tk transportKind, callerTenant string, extraOpts []server.ServerOption, seed func(*node.Node)) *sdk.Client {
	t.Helper()
	c := cell{backend: database.BackendMemory, mode: raft, transport: tk, smType: "memory"}
	return bootConfiguredCell(t, tk, callerTenant, extraOpts, func(n *node.Node) {
		awaitWritable(t, c, n.Client().KV())
		seed(n)
	}, c.config(t),
		func(cfg *qrdbconfig.Config, opts []server.ServerOption) (*node.Node, error) {
			return node.NewClusteredNode(context.Background(), cfg, map[uint64]string{1: cfg.Raft.RaftAddress}, opts)
		})
}

// standaloneCellConfig is the configuration of a standalone node carrying
// exactly the one listener of tk.
func standaloneCellConfig(t *testing.T, tk transportKind) *qrdbconfig.Config {
	t.Helper()

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Server.Host = "127.0.0.1"
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"

	// Exactly one listener per cell, as in the guarded matrix: a cell tests one
	// transport and starting the others spends ports on paths it never calls.
	cfg.Protocols.REST = tk == restTransport
	cfg.Protocols.GRPC = tk == grpcTransport
	cfg.Protocols.QUIC = tk == quicTransport
	cfg.Protocols.Unix = tk == unixTransport
	cfg.Protocols.MCP = tk == mcpTransport
	switch tk {
	case grpcTransport:
		cfg.Server.GRPCPort = freeTCPPort(t)
	case quicTransport:
		cfg.Server.QUICPort = freeUDPPort(t)
	case restTransport:
		cfg.Server.AdminPort = freeTCPPort(t)
	case unixTransport:
		cfg.Unix.SocketPath = unixSocketPath(t)
	case mcpTransport:
		cfg.MCP.Port = freeTCPPort(t)
	}
	return cfg
}

// bootConfiguredCell boots cfg with start, runs seed against the node and
// returns a client reaching it over tk.
func bootConfiguredCell(t *testing.T, tk transportKind, callerTenant string, extraOpts []server.ServerOption, seed func(*node.Node), cfg *qrdbconfig.Config, start func(*qrdbconfig.Config, []server.ServerOption) (*node.Node, error)) *sdk.Client {
	t.Helper()

	var serverOpts []server.ServerOption
	var ca *qrdbdharness.CA
	var clientKP *qrdbdharness.KeyPair
	if tk.remote() {
		ca, clientKP, serverOpts = remoteServerTLS(t, callerTenant)
	}
	serverOpts = append(serverOpts, extraOpts...)

	n, err := start(cfg, serverOpts)
	if err != nil {
		t.Fatalf("boot %s: %v", tk, err)
	}
	t.Cleanup(func() { _ = n.Close() })

	seed(n)

	return clientOfCell(t, tk, n, callerTenant, ca, clientKP)
}

// clientOfCell returns an SDK client that reaches n over tk: the node's own
// in-process client for the embedded cell, else one that presents clientKP,
// which it binds to the user "matrix" of callerTenant.
func clientOfCell(t *testing.T, tk transportKind, n *node.Node, callerTenant string, ca *qrdbdharness.CA, clientKP *qrdbdharness.KeyPair) *sdk.Client {
	t.Helper()
	if !tk.remote() {
		return n.Client()
	}

	enrollMatrixCert(t, n, callerTenant, clientKP)

	clientCert, err := clientKP.TLSCertificate()
	if err != nil {
		t.Fatalf("client TLS cert: %v", err)
	}
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      ca.Pool,
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS13,
	}

	sdkClient, err := sdk.NewClient(tk.dial(t, n, tlsCfg))
	if err != nil {
		t.Fatalf("new SDK client: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })
	if err := sdkClient.Connect(boundedCtx(t)); err != nil {
		t.Fatalf("%s connect: %v", tk, err)
	}
	return sdkClient
}

// seedIdentityFixtures creates the role and the user the negative cases need,
// and grants the acting certificate the identity permissions the matrix
// exercises.
//
// The grant is deliberately complete for users and roles: a permission the
// cell lacks turns a not-found cell into a permission-denied cell, and the
// assertion would then pass or fail for a reason unrelated to absence. That
// masking is real — the first run of this measurement reported
// GetUserByCertThumbprint and DeleteUser as generic errors on four transports
// purely because the seeded role could not call them.
func seedIdentityFixtures(t *testing.T, n *node.Node, extraPerms ...permission.Permission) (roleID string, realUserID uint64) {
	t.Helper()
	svc := n.Services()
	ctx := boundedCtx(t)

	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name:     "notfound-matrix",
		TenantID: tenantid.System,
		Permissions: append([]permission.Permission{
			permission.UsersCreate, permission.UsersRead, permission.UsersUpdate,
			permission.UsersDelete, permission.UsersList,
			permission.UsersEnable, permission.UsersDisable,
			permission.UsersGetByCertThumbprint, permission.UsersAddCertBinding,
			permission.UsersRemoveCertBinding,
			permission.RolesCreate, permission.RolesRead, permission.RolesList,
			permission.RolesAssign, permission.RolesUnassign,
			permission.AdminHealth, permission.AdminStatus,
		}, extraPerms...),
	})
	if err != nil {
		t.Fatalf("create role: %v", err)
	}

	// Username "matrix" is the subject the harness CA issues the client
	// certificate to, so this is the identity a remote cell authenticates as.
	u, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true,
		Username:             "matrix",
		TenantID:             tenantid.System,
		RoleIDs:              []string{r.ID},
	})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	return r.ID, u.ID
}
