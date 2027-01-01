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

package sdk_test

import (
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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

// recordsDB is the database that holds the test program's records in each
// tenant.
const recordsDB = "records"

// programPerms are what the program's principal is granted in a tenant.
var programPerms = []permission.Permission{
	permission.DatabasesRead, permission.TransactionExecute,
	permission.KVGet, permission.KVPut, permission.KVDelete, permission.KVList, permission.KVExists,
}

// remoteKind is one remote transport: the address a node serves it at, the
// network of that address, and its constructor.
type remoteKind struct {
	name    string
	network string
	addr    func(n *node.Node) string
	dial    func(addr string, cfg *tls.Config) (transport.Transport, error)
}

var remoteKinds = []remoteKind{
	{"rest", "tcp", func(n *node.Node) string { return n.Server().RESTAddr() }, func(addr string, cfg *tls.Config) (transport.Transport, error) {
		return rest.New(transport.WithAddress("https://"+addr), transport.WithTLSConfig(cfg))
	}},
	{"grpc", "tcp", func(n *node.Node) string { return n.Server().GRPCAddr() }, func(addr string, cfg *tls.Config) (transport.Transport, error) {
		return grpctransport.New(transport.WithAddress(addr), transport.WithTLSConfig(cfg))
	}},
	{"quic", "udp", func(n *node.Node) string { return n.Server().QUICAddr() }, func(addr string, cfg *tls.Config) (transport.Transport, error) {
		return quictransport.New(transport.WithAddress(addr), transport.WithTLSConfig(cfg))
	}},
	{"mcp", "tcp", func(n *node.Node) string { return n.Server().MCPAddr() }, func(addr string, cfg *tls.Config) (transport.Transport, error) {
		return mcptransport.New(transport.WithAddress("https://"+addr+"/mcp"), transport.WithTLSConfig(cfg))
	}},
	{"unix", "unix", func(n *node.Node) string { return n.Server().UnixAddr() }, func(addr string, cfg *tls.Config) (transport.Transport, error) {
		return unixtransport.New(transport.WithAddress(addr), transport.WithTLSConfig(cfg))
	}},
}

// eachRemote runs fn once for each remote transport.
func eachRemote(t *testing.T, fn func(t *testing.T, k remoteKind)) {
	t.Helper()
	for _, k := range remoteKinds {
		t.Run(k.name, func(t *testing.T) { fn(t, k) })
	}
}

func remoteContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// credentialMap is a TenantCredentialSource over a map. It records the ids it
// was asked for.
type credentialMap struct {
	mu    sync.Mutex
	certs map[string]*tls.Certificate
	asked []string
	err   error
	// answering runs between the choice of an answer and its return.
	answering func()
}

func (c *credentialMap) TenantCredential(_ context.Context, tenantID string) (*tls.Certificate, error) {
	c.mu.Lock()
	c.asked = append(c.asked, tenantID)
	cert, err, answering := c.certs[tenantID], c.err, c.answering
	c.mu.Unlock()
	if answering != nil {
		answering()
	}
	if err != nil {
		return nil, err
	}
	return cert, nil
}

// fail has every answer be err, until it is called with nil.
func (c *credentialMap) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = err
}

// onAnswer sets what runs before an answer is returned.
func (c *credentialMap) onAnswer(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.answering = fn
}

// set changes the certificate of a tenant. With nil it has none any more.
func (c *credentialMap) set(tenantID string, cert *tls.Certificate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.certs[tenantID] = cert
}

// dials records how often each tenant was dialed, and how often a transport of
// each was closed.
type dials struct {
	mu     sync.Mutex
	count  map[string]int
	closed map[string]int
}

func (d *dials) add(tenantID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.count == nil {
		d.count = make(map[string]int)
	}
	d.count[tenantID]++
}

func (d *dials) counts() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.count)
}

// closes returns how many transports of a tenant were closed.
func (d *dials) closes(tenantID string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closed[tenantID]
}

// record returns tr, whose Close is counted for the tenant. One that cannot be
// confined is returned as it is.
func (d *dials) record(tenantID string, tr transport.Transport) transport.Transport {
	if scoper, ok := tr.(transport.DatabaseScoper); ok {
		return &recordedTransport{Transport: tr, DatabaseScoper: scoper, tenantID: tenantID, dials: d}
	}
	return tr
}

// recordedTransport is a dialed transport whose Close is counted.
type recordedTransport struct {
	transport.Transport
	transport.DatabaseScoper
	tenantID string
	dials    *dials
}

func (r *recordedTransport) Close() error {
	err := r.Transport.Close()
	r.dials.mu.Lock()
	defer r.dials.mu.Unlock()
	if r.dials.closed == nil {
		r.dials.closed = make(map[string]int)
	}
	r.dials.closed[r.tenantID]++
	return err
}

// remoteCluster is one node that serves every remote transport and hosts the
// tenants a test onboards.
type remoteCluster struct {
	n  *node.Node
	ca *qrdbdharness.CA
	op *sdk.Client
}

// remoteTenant is a barrier-isolated tenant with recordsDB in it.
type remoteTenant struct {
	id    string
	admin *sdk.Client
}

// newRemoteCluster boots a standalone node with all remote transports.
func newRemoteCluster(t *testing.T) *remoteCluster {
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
	cfg.Unix.SocketPath = filepath.Join(shortDir(t), "s")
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

	c := &remoteCluster{n: n, ca: ca}
	c.op = c.login(t, c.newSystemPrincipal(t, "onboarder", permission.TenantsCreate, permission.TenantsCreateCross,
		permission.TenantsRead, permission.VolumePoolCreate, permission.DatabasesCreate, permission.DatabasesRead))
	if _, err := c.op.VolumePools().CreatePool(remoteContext(t), &transport.CreateVolumePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("create volume pool: %v", err)
	}
	return c
}

// shortDir returns a temporary directory whose path leaves room for a socket
// name, which one of t.TempDir may not.
func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "qrdb")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// login connects a client over gRPC.
func (c *remoteCluster) login(t *testing.T, cert *tls.Certificate) *sdk.Client {
	t.Helper()
	tr, err := grpctransport.New(transport.WithAddress(c.n.Server().GRPCAddr()), transport.WithTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{*cert}, RootCAs: c.ca.Pool, MinVersion: tls.VersionTLS13,
	}))
	if err != nil {
		t.Fatalf("gRPC transport: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	if err := cl.Connect(remoteContext(t)); err != nil {
		t.Fatalf("connect: %v", err)
	}
	return cl
}

// newSystemPrincipal creates an account of the system tenant and returns the
// certificate bound to it.
func (c *remoteCluster) newSystemPrincipal(t *testing.T, name string, perms ...permission.Permission) *tls.Certificate {
	t.Helper()
	ctx, svc := remoteContext(t), c.n.Services()
	id := c.newUser(ctx, t, sdk.SystemTenantID, name, perms)
	pair := issue(t, c.ca, name, sdk.SystemTenantID)
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	if _, err := svc.User.AddCertBinding(ctx, id, user.ComputeSPKIThumbprint(leaf), leaf.NotAfter.Unix()); err != nil {
		t.Fatalf("bind %s: %v", name, err)
	}
	return pair
}

// newUser creates a user of a tenant with a custom role and returns its id.
func (c *remoteCluster) newUser(ctx context.Context, t *testing.T, tenantID, name string, perms []permission.Permission) uint64 {
	t.Helper()
	svc := c.n.Services()
	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{Name: name, TenantID: tenantID, Permissions: perms})
	if err != nil {
		t.Fatalf("create role %s: %v", name, err)
	}
	u, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: name, TenantID: tenantID, RoleIDs: []string{r.ID},
	})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	return u.ID
}

// issue returns a certificate of a tenant signed by ca.
func issue(t *testing.T, ca *qrdbdharness.CA, name, tenantID string) *tls.Certificate {
	t.Helper()
	kp, err := ca.Issue(t.TempDir(), qrdbdharness.WithSubject(name, tenantID))
	if err != nil {
		t.Fatalf("issue %s: %v", name, err)
	}
	pair, err := kp.TLSCertificate()
	if err != nil {
		t.Fatalf("%s certificate: %v", name, err)
	}
	return &pair
}

// newTenant onboards a tenant with a barrier of its own and creates recordsDB
// in it.
func (c *remoteCluster) newTenant(t *testing.T, id string) *remoteTenant {
	t.Helper()
	adminKey, adminCSR, err := certtest.NewCSR(id + "-admin")
	if err != nil {
		t.Fatalf("admin CSR: %v", err)
	}
	_, soCSR, err := certtest.NewCSR(id + "-so")
	if err != nil {
		t.Fatalf("SO CSR: %v", err)
	}
	resp, err := c.op.Tenants().CreateTenant(remoteContext(t), &transport.CreateTenantRequest{
		ID: id, Name: id, IsolationType: transport.TenantIsolationBarrier,
		AdminUsername: id + "-admin", AdminCSRPEM: string(adminCSR),
		SOUsername: id + "-so", SOCSRPEM: string(soCSR), SOPin: transport.Secret("so-pin-1234"),
	})
	if err != nil {
		t.Fatalf("create tenant %s: %v", id, err)
	}
	pair, err := tls.X509KeyPair([]byte(resp.Admin.CertPEM), adminKey)
	if err != nil {
		t.Fatalf("admin key pair: %v", err)
	}
	signer, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		t.Fatalf("admin key %T is no crypto.Signer", pair.PrivateKey)
	}
	if _, err := c.login(t, &pair).Tenants().TenantBarrierInit(remoteContext(t), &transport.TenantBarrierInitRequest{
		TenantID: id, Strategy: "passphrase", Passphrase: []byte("correct horse battery staple"), Signer: signer,
	}); err != nil {
		t.Fatalf("initialize the barrier of %s: %v", id, err)
	}
	tn := &remoteTenant{id: id, admin: c.login(t, &pair)}
	createRecordsDB(t, tn.admin)
	return tn
}

func createRecordsDB(t *testing.T, cl *sdk.Client) {
	t.Helper()
	if _, err := cl.Database().CreateDatabase(remoteContext(t), transport.CreateDatabaseRequest{
		Name: recordsDB, Backend: string(database.BackendMemory),
	}); err != nil {
		t.Fatalf("create database: %v", err)
	}
}

// newPrincipal creates a user of the tenant with a custom role and returns the
// certificate the tenant's Admin issued for it.
func (c *remoteCluster) newPrincipal(t *testing.T, tn *remoteTenant, name string, perms ...permission.Permission) *tls.Certificate {
	t.Helper()
	c.newUser(tenant.WithTenantID(remoteContext(t), tn.id), t, tn.id, name, perms)
	return tn.issue(t, name)
}

// issue returns a certificate the tenant's Admin issued for one of its users.
func (tn *remoteTenant) issue(t *testing.T, name string) *tls.Certificate {
	t.Helper()
	keyPEM, csrPEM, err := certtest.NewCSR(name)
	if err != nil {
		t.Fatalf("%s CSR: %v", name, err)
	}
	issued, err := tn.admin.Certs().IssueCert(remoteContext(t), &transport.IssueCertRequest{Username: name, CSRPEM: string(csrPEM)})
	if err != nil {
		t.Fatalf("issue %s: %v", name, err)
	}
	pair, err := tls.X509KeyPair([]byte(issued.CertPEM), keyPEM)
	if err != nil {
		t.Fatalf("%s key pair: %v", name, err)
	}
	return &pair
}

// seal seals the tenant through its own verb.
func (tn *remoteTenant) seal(t *testing.T) {
	t.Helper()
	if err := tn.admin.Tenants().TenantBarrierSeal(remoteContext(t), &transport.TenantBarrierSealRequest{TenantID: tn.id}); err != nil {
		t.Fatalf("seal %s: %v", tn.id, err)
	}
}

// remoteResolver is a resolver under test with what it was given.
type remoteResolver struct {
	*sdk.RemoteTenantStoreResolver
	creds *credentialMap
	dials *dials
}

// resolver returns a resolver whose program dials the node over k with certs.
// Options change its configuration.
func (c *remoteCluster) resolver(t *testing.T, k remoteKind, certs map[string]*tls.Certificate, opts ...func(*sdk.RemoteTenantStoreConfig)) *remoteResolver {
	t.Helper()
	return newRemoteResolver(t, k, k.addr(c.n), c.ca.Pool, certs, opts...)
}

func newRemoteResolver(t *testing.T, k remoteKind, addr string, roots *x509.CertPool, certs map[string]*tls.Certificate, opts ...func(*sdk.RemoteTenantStoreConfig)) *remoteResolver {
	t.Helper()
	r := &remoteResolver{creds: &credentialMap{certs: certs}, dials: &dials{}}
	cfg := sdk.RemoteTenantStoreConfig{
		Credentials: r.creds,
		Dial: func(_ context.Context, tenantID string, tlsConfig *tls.Config) (transport.Transport, error) {
			r.dials.add(tenantID)
			tlsConfig.ServerName = "127.0.0.1"
			tr, err := k.dial(addr, tlsConfig)
			if err != nil {
				return nil, err
			}
			return r.dials.record(tenantID, tr), nil
		},
		Database:    recordsDB,
		TrustDomain: qrdbconfig.DefaultClusterTrustDomain,
		RootCAs:     roots,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	var err error
	if r.RemoteTenantStoreResolver, err = sdk.NewRemoteTenantStoreResolver(cfg); err != nil {
		t.Fatalf("NewRemoteTenantStoreResolver: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// withDatabase names another database.
func withDatabase(name string) func(*sdk.RemoteTenantStoreConfig) {
	return func(cfg *sdk.RemoteTenantStoreConfig) { cfg.Database = name }
}

// mustResolve returns the store of a tenant.
func (r *remoteResolver) mustResolve(t *testing.T, tenantID string) kvstore.KVStore {
	t.Helper()
	store, err := r.Resolve(remoteContext(t), tenantID)
	if err != nil {
		t.Fatalf("Resolve(%q): %v", tenantID, err)
	}
	return store
}

// path is a test-controlled path between a client and a node. It forwards
// everything until hold, after which the node's answers are discarded.
type path struct {
	addr string
	// accepted counts the connections of a stream network, and open those the
	// client has not ended.
	accepted, open atomic.Int64
	held           atomic.Bool

	mu    sync.Mutex
	conns []io.Closer
	done  bool
}

// newPath returns a path to target.
func newPath(t *testing.T, network, target string) *path {
	t.Helper()
	p := &path{}
	t.Cleanup(p.cut)
	if network == "udp" {
		p.servePackets(t, target)
		return p
	}
	listen := "127.0.0.1:0"
	if network == "unix" {
		listen = filepath.Join(shortDir(t), "p")
	}
	lis, err := net.Listen(network, listen)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p.addr = lis.Addr().String()
	p.track(lis)
	go func() {
		for {
			down, err := lis.Accept()
			if err != nil {
				return
			}
			p.accepted.Add(1)
			up, err := net.Dial(network, target)
			if err != nil {
				_ = down.Close()
				continue
			}
			p.track(down, up)
			p.open.Add(1)
			go func() {
				defer p.open.Add(-1)
				p.copyStream(up, down, nil)
			}()
			go p.copyStream(down, up, &p.held)
		}
	}()
	return p
}

// copyStream copies src to dst and discards what arrives while discard is set.
func (p *path) copyStream(dst, src net.Conn, discard *atomic.Bool) {
	defer func() { _ = dst.Close(); _ = src.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 && (discard == nil || !discard.Load()) {
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// servePackets forwards datagrams. Each client has a socket of its own to the
// target, so that an answer goes to the client it is for.
func (p *path) servePackets(t *testing.T, target string) {
	t.Helper()
	front, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p.addr = front.LocalAddr().String()
	p.track(front)
	go func() {
		ups := make(map[netip.AddrPort]net.Conn)
		buf := make([]byte, 64<<10)
		for {
			n, src, err := front.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			up, ok := ups[src]
			if !ok {
				if up, err = net.Dial("udp4", target); err != nil {
					continue
				}
				ups[src] = up
				p.track(up)
				go p.answerPackets(front, up, src)
			}
			_, _ = up.Write(buf[:n])
		}
	}()
}

// answerPackets sends dst what the target answers on up, until up is closed.
func (p *path) answerPackets(front *net.UDPConn, up net.Conn, dst netip.AddrPort) {
	buf := make([]byte, 64<<10)
	for {
		n, err := up.Read(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err == nil && !p.held.Load() {
			_, _ = front.WriteToUDPAddrPort(buf[:n], dst)
		}
	}
}

// track has cut close conns.
func (p *path) track(conns ...io.Closer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		for _, c := range conns {
			_ = c.Close()
		}
		return
	}
	p.conns = append(p.conns, conns...)
}

// assertOpen waits until the client has want connections over p. gRPC and the
// Unix socket are checked, where a transport is one connection.
func (p *path) assertOpen(t *testing.T, k remoteKind, want int64) {
	t.Helper()
	if k.name != "grpc" && k.name != "unix" {
		return
	}
	deadline := time.Now().Add(10 * time.Second)
	for p.open.Load() != want {
		if time.Now().After(deadline) {
			t.Errorf("%d connections are open, want %d", p.open.Load(), want)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// hold discards everything the node answers from now on.
func (p *path) hold() { p.held.Store(true) }

// cut ends the path and every connection over it.
func (p *path) cut() {
	p.mu.Lock()
	conns := p.conns
	p.conns, p.done = nil, true
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}
