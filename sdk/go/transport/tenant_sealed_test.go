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

package transport_test

import (
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc/codes"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
	unixtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
)

// sealedTenant is the barrier-isolated tenant the tests seal.
const sealedTenant = "vault"

// sealedTenantNode is one node that serves every remote transport and hosts
// sealedTenant.
type sealedTenantNode struct {
	n  *node.Node
	ca *qrdbdharness.CA
	// admin is sealedTenant's Admin, logged in over gRPC.
	admin *sdk.Client
}

// remoteDialers build the client of each remote transport of a node.
var remoteDialers = []struct {
	name string
	dial func(n *node.Node, cfg *tls.Config) (transport.Transport, error)
}{
	{"rest", func(n *node.Node, cfg *tls.Config) (transport.Transport, error) {
		return rest.New(transport.WithAddress("https://"+n.Server().RESTAddr()), transport.WithTLSConfig(cfg))
	}},
	{"grpc", func(n *node.Node, cfg *tls.Config) (transport.Transport, error) {
		return grpctransport.New(transport.WithAddress(n.Server().GRPCAddr()), transport.WithTLSConfig(cfg))
	}},
	{"quic", func(n *node.Node, cfg *tls.Config) (transport.Transport, error) {
		return quictransport.New(transport.WithAddress(n.Server().QUICAddr()), transport.WithTLSConfig(cfg))
	}},
	{"mcp", func(n *node.Node, cfg *tls.Config) (transport.Transport, error) {
		return mcptransport.New(transport.WithAddress("https://"+n.Server().MCPAddr()+"/mcp"), transport.WithTLSConfig(cfg))
	}},
	{"unix", func(n *node.Node, cfg *tls.Config) (transport.Transport, error) {
		return unixtransport.New(transport.WithAddress(n.Server().UnixAddr()), transport.WithTLSConfig(cfg))
	}},
}

// login connects over the dialer's transport with the given certificate.
func (s *sealedTenantNode) login(t *testing.T, name string, certPEM, keyPEM []byte) *sdk.Client {
	t.Helper()
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	for _, d := range remoteDialers {
		if d.name != name {
			continue
		}
		tr, err := d.dial(s.n, &tls.Config{
			Certificates: []tls.Certificate{pair}, RootCAs: s.ca.Pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13,
		})
		if err != nil {
			t.Fatalf("%s transport: %v", name, err)
		}
		cl, err := sdk.NewClient(tr)
		if err != nil {
			t.Fatalf("%s client: %v", name, err)
		}
		t.Cleanup(func() { _ = cl.Close() })
		if err := cl.Connect(testContext(t)); err != nil {
			t.Fatalf("%s connect: %v", name, err)
		}
		return cl
	}
	t.Fatalf("no dialer %q", name)
	return nil
}

// newOperator creates a system-tenant account that holds perms and returns its
// certificate.
func (s *sealedTenantNode) newOperator(t *testing.T, name string, perms ...permission.Permission) *qrdbdharness.KeyPair {
	t.Helper()
	ctx, svc := testContext(t), s.n.Services()
	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{Name: name, TenantID: tenantid.System, Permissions: perms})
	if err != nil {
		t.Fatalf("create role %s: %v", name, err)
	}
	u, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: name, TenantID: tenantid.System, RoleIDs: []string{r.ID},
	})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	kp, err := s.ca.Issue(t.TempDir(), qrdbdharness.WithSubject(name, tenantid.System))
	if err != nil {
		t.Fatalf("issue %s: %v", name, err)
	}
	pair, err := kp.TLSCertificate()
	if err != nil {
		t.Fatalf("%s certificate: %v", name, err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	if _, err := svc.User.AddCertBinding(ctx, u.ID, user.ComputeSPKIThumbprint(leaf), leaf.NotAfter.Unix()); err != nil {
		t.Fatalf("bind %s: %v", name, err)
	}
	return kp
}

// newSealedTenantNode boots a node and onboards sealedTenant on it, its
// barrier initialized by its own Admin and still unsealed.
func newSealedTenantNode(t *testing.T) *sealedTenantNode {
	t.Helper()
	ca, err := qrdbdharness.NewCA(t.TempDir())
	if err != nil {
		t.Fatalf("CA: %v", err)
	}
	serverKP, err := ca.Issue(t.TempDir(), qrdbdharness.WithSubject("node", ""), qrdbdharness.WithServerAuth())
	if err != nil {
		t.Fatalf("server certificate: %v", err)
	}
	serverCert, err := serverKP.TLSCertificate()
	if err != nil {
		t.Fatalf("server TLS certificate: %v", err)
	}
	// Not t.TempDir: its path can exceed the socket path limit.
	sockDir, err := os.MkdirTemp("", "qrdb")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Server.Host = "127.0.0.1"
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: t.TempDir()}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Auth.MTLSBindingPolicy = "required"
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = true, true, true
	cfg.Protocols.MCP, cfg.Protocols.Unix = true, true
	cfg.Unix.SocketPath = filepath.Join(sockDir, "s")
	for _, port := range []*int{&cfg.Server.AdminPort, &cfg.Server.GRPCPort, &cfg.MCP.Port} {
		if *port, err = qrdbdharness.ReserveTCPPort(); err != nil {
			t.Fatalf("reserve port: %v", err)
		}
	}
	if cfg.Server.QUICPort, err = qrdbdharness.ReserveUDPPort(); err != nil {
		t.Fatalf("reserve UDP port: %v", err)
	}

	soPINs, err := auth.NewSOAuthenticator(kvstore.NewMemoryKVStore(), audit.NewRingBuffer(64), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("SO PIN store: %v", err)
	}
	n, err := node.NewStandaloneNode(context.Background(), cfg, []server.ServerOption{
		server.WithTLS(&tls.Config{
			Certificates: []tls.Certificate{serverCert}, ClientCAs: ca.Pool,
			ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS13,
		}),
		server.WithSOAuthenticator(soPINs),
	})
	if err != nil {
		t.Fatalf("boot: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	s := &sealedTenantNode{n: n, ca: ca}

	opKP := s.newOperator(t, "onboarder", permission.TenantsCreate, permission.TenantsCreateCross, permission.TenantsRead, permission.VolumePoolCreate)
	op := s.login(t, "grpc", opKP.CertPEM, opKP.KeyPEM)
	if _, err := op.VolumePools().CreatePool(testContext(t), &transport.CreateVolumePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("create volume pool: %v", err)
	}

	adminKey, adminCSR, err := certtest.NewCSR("vera")
	if err != nil {
		t.Fatalf("admin CSR: %v", err)
	}
	_, soCSR, err := certtest.NewCSR("ciso")
	if err != nil {
		t.Fatalf("SO CSR: %v", err)
	}
	resp, err := op.Tenants().CreateTenant(testContext(t), &transport.CreateTenantRequest{
		ID: sealedTenant, Name: sealedTenant, IsolationType: transport.TenantIsolationBarrier,
		AdminUsername: "vera", AdminCSRPEM: string(adminCSR),
		SOUsername: "ciso", SOCSRPEM: string(soCSR), SOPin: transport.Secret("ciso-pin-1234"),
	})
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	adminCert := []byte(resp.Admin.CertPEM)
	pair, err := tls.X509KeyPair(adminCert, adminKey)
	if err != nil {
		t.Fatalf("admin key pair: %v", err)
	}
	signer, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		t.Fatalf("admin key %T is no crypto.Signer", pair.PrivateKey)
	}
	if _, err := s.login(t, "grpc", adminCert, adminKey).Tenants().TenantBarrierInit(testContext(t), &transport.TenantBarrierInitRequest{
		TenantID: sealedTenant, Strategy: "passphrase", Passphrase: []byte("correct horse battery staple"), Signer: signer,
	}); err != nil {
		t.Fatalf("initialize the tenant's barrier: %v", err)
	}
	s.admin = s.login(t, "grpc", adminCert, adminKey)
	return s
}

// newMember creates an account of sealedTenant with a custom role and returns
// the certificate the tenant's Admin issued for it.
func (s *sealedTenantNode) newMember(t *testing.T, name string, perms ...permission.Permission) (certPEM, keyPEM []byte) {
	t.Helper()
	ctx, svc := tenant.WithTenantID(testContext(t), sealedTenant), s.n.Services()
	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{Name: name, TenantID: sealedTenant, Permissions: perms})
	if err != nil {
		t.Fatalf("create role %s: %v", name, err)
	}
	if _, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: name, TenantID: sealedTenant, RoleIDs: []string{r.ID},
	}); err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	keyPEM, csrPEM, err := certtest.NewCSR(name)
	if err != nil {
		t.Fatalf("%s CSR: %v", name, err)
	}
	issued, err := s.admin.Certs().IssueCert(testContext(t), &transport.IssueCertRequest{Username: name, CSRPEM: string(csrPEM)})
	if err != nil {
		t.Fatalf("issue %s: %v", name, err)
	}
	return []byte(issued.CertPEM), keyPEM
}

// unavailableStatus is the status of an unavailable refusal on each transport,
// as RequestError.StatusCode carries it.
var unavailableStatus = map[string]int{
	"rest": http.StatusServiceUnavailable,
	"grpc": int(codes.Unavailable),
	"unix": int(codes.Unavailable),
	"quic": int(quicwire.StatusUnavailable),
	"mcp":  int(mcpwire.CodeUnavailable),
}

// assertUnavailable checks that err is the unavailable refusal of the named
// transport and returns it.
func assertUnavailable(t *testing.T, name string, err error) *transport.RequestError {
	t.Helper()
	refused, ok := errors.AsType[*transport.RequestError](err)
	if !ok {
		t.Fatalf("err = %T %v, want the refusal of a sealed tenant", err, err)
	}
	if want := unavailableStatus[name]; refused.StatusCode != want {
		t.Errorf("status = %d, want %d", refused.StatusCode, want)
	}
	return refused
}

// TestTenantSealed_EveryTransport seals a tenant through its own verb on a real
// node. A user of the tenant, refused at authentication, is told the tenant is
// sealed. An operator of the system tenant, whose certificate does not name
// it, asks for the same tenant's records and gets the same status without the
// reason.
func TestTenantSealed_EveryTransport(t *testing.T) {
	s := newSealedTenantNode(t)
	bobCert, bobKey := s.newMember(t, "bob", permission.KVGet, permission.KVPut)
	outsider := s.newOperator(t, "outsider", permission.UsersList, permission.UsersListCross)

	bobs, outsiders := map[string]*sdk.Client{}, map[string]*sdk.Client{}
	for _, d := range remoteDialers {
		bobs[d.name] = s.login(t, d.name, bobCert, bobKey)
		if err := bobs[d.name].KV().Put(testContext(t), "k-"+d.name, []byte("v")); err != nil {
			t.Fatalf("%s: write while unsealed: %v", d.name, err)
		}
		outsiders[d.name] = s.login(t, d.name, outsider.CertPEM, outsider.KeyPEM)
		if _, err := outsiders[d.name].Users().ListUsers(testContext(t), &transport.ListUsersRequest{TenantID: sealedTenant, PageSize: 10}); err != nil {
			t.Fatalf("%s: list the tenant's users while unsealed: %v", d.name, err)
		}
	}
	if err := s.admin.Tenants().TenantBarrierSeal(testContext(t), &transport.TenantBarrierSealRequest{TenantID: sealedTenant}); err != nil {
		t.Fatalf("seal the tenant: %v", err)
	}

	for _, d := range remoteDialers {
		t.Run(d.name, func(t *testing.T) {
			for what, bob := range map[string]*sdk.Client{
				"open connection": bobs[d.name],
				"new connection":  s.login(t, d.name, bobCert, bobKey),
			} {
				_, err := bob.KV().Get(testContext(t), "k-"+d.name)
				assertUnavailable(t, d.name, err)
				if !transport.IsTenantSealed(err) {
					t.Errorf("%s: IsTenantSealed(%T %v) = false for a user of the sealed tenant", what, err, err)
				}
				if transport.IsBarrierSealed(err) {
					t.Errorf("%s: IsBarrierSealed(%v) = true: the node is not sealed", what, err)
				}
			}

			_, err := outsiders[d.name].Users().ListUsers(testContext(t), &transport.ListUsersRequest{TenantID: sealedTenant, PageSize: 10})
			refused := assertUnavailable(t, d.name, err)
			if transport.IsTenantSealed(err) || refused.Reason != "" {
				t.Errorf("a caller whose certificate names another tenant was given the reason %q", refused.Reason)
			}
		})
	}
}

func TestIsTenantSealed_OnlyItsReason(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"sealed tenant", &transport.RequestError{Reason: replicaforward.ReasonTenantSealed}, true},
		{"unavailable without a reason", &transport.RequestError{StatusCode: http.StatusServiceUnavailable}, false},
		{"a replica that is no leader", &transport.RequestError{Reason: replicaforward.ReasonNotLeader}, false},
		{"unconfirmed seal state", &transport.RequestError{Reason: replicaforward.ReasonSealStateUnconfirmed}, false},
		{"sealed node", &transport.BarrierSealedError{}, false},
	} {
		if got := transport.IsTenantSealed(tc.err); got != tc.want {
			t.Errorf("%s: IsTenantSealed = %v, want %v", tc.name, got, tc.want)
		}
	}
}
