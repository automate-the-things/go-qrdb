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

//go:build qrdb_mysql

package mysql

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// certIdentity admits every client with a certificate, and passes on the
// certificate it authenticated.
type certIdentity struct{ certs chan []byte }

func (a *certIdentity) Authenticate(ctx context.Context) (*auth.Identity, error) {
	state := auth.TLSStateFromContext(ctx)
	if state == nil || len(state.PeerCertificates) == 0 {
		return nil, auth.ErrNoPeerCertificate
	}
	a.certs <- state.PeerCertificates[0].Raw
	return &auth.Identity{Subject: "alice", TenantID: privilegeWireTenant}, nil
}

func (a *certIdentity) Name() string { return "test-cert" }

// startRelayNode starts the MySQL server of a relay cluster's node and returns
// its address and the certificates it authenticates clients by.
func startRelayNode(t *testing.T, node *sqltest.RelayNode, opts ...ServerOption) (string, <-chan []byte) {
	t.Helper()
	id := &certIdentity{certs: make(chan []byte, 16)}
	mw := authmw.New(nil, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(id))
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", append([]ServerOption{
		WithDatabaseName("qrdb"),
		WithServiceRegistry(sqltest.NewHarness().Registry),
		WithTLS(node.TLS),
		WithL4Relay(node.Relay),
		WithAuthMiddleware(mw),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)...)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)
	return srv.Addr(), id.certs
}

// relayClient is a go-sql-driver client with one connection.
type relayClient struct {
	*sql.Conn
	// addr is the client's address, and leaf the certificate it was shown.
	addr string
	leaf []byte
}

// sha256Answer is a client's answer to the mysql_native_password challenge. It
// has the size of the method's own answer and is made from the challenge and
// the password too, with SHA-256 for SHA-1, which fips140=only refuses. The
// listener identifies a client by its certificate and compares no answer.
type sha256Answer struct{}

func (sha256Answer) InitAuth(_ context.Context, challenge []byte, client *gomysql.AuthContext) ([]byte, error) {
	if client.Password() == "" {
		return nil, nil
	}
	const answerSize = 20
	sum := sha256.Sum256(append([]byte(client.Password()), challenge...))
	return sum[:answerSize], nil
}

func (sha256Answer) ContinuationAuth(context.Context, []byte, []byte, *gomysql.AuthContext) ([]byte, error) {
	return nil, gomysql.ErrMalformPkt
}

// dialRelay connects a client to addr, over TLS unless clientTLS is nil. A
// client with a password answers the server's challenge with sha256Answer.
func dialRelay(t *testing.T, addr string, clientTLS *tls.Config, password string) (*relayClient, error) {
	t.Helper()
	c := &relayClient{}
	gomysql.RegisterAuthPlugin("mysql_native_password", func() gomysql.AuthPlugin { return sha256Answer{} })
	cfg := gomysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd, cfg.DBName = "tcp", addr, "alice", password, "qrdb"
	cfg.Logger = &gomysql.NopLogger{}
	if clientTLS != nil {
		cfg.TLS = clientTLS.Clone()
		cfg.TLS.VerifyConnection = func(state tls.ConnectionState) error {
			c.leaf = state.PeerCertificates[0].Raw
			return nil
		}
	}
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, network, addr)
		if err == nil {
			c.addr = conn.LocalAddr().String()
		}
		return conn, err
	}
	connector, err := gomysql.NewConnector(cfg)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c.Conn, err = db.Conn(ctx)
	return c, err
}

func requireSelectOne(t *testing.T, c *relayClient) {
	t.Helper()
	var one int
	require.NoError(t, c.QueryRowContext(t.Context(), "SELECT 1").Scan(&one))
	require.Equal(t, 1, one)
}

func TestL4Relay_MySQL_GreetingThenRelay(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, nil)
	// The relaying node's own server writes the greeting under this timeout,
	// which must not reach what is relayed after it.
	const timeout = 500 * time.Millisecond
	relaying, relayingCerts := startRelayNode(t, cluster.Relaying, WithWriteTimeout(timeout), WithWaitTimeout(timeout))
	startRelayNode(t, cluster.Serving)

	// The client answers a password challenge made from the relaying node's
	// greeting, which the serving node did not send.
	for name, password := range map[string]string{"no password": "", "password": "secret"} {
		t.Run(name, func(t *testing.T) {
			handshakes := cluster.Serving.Handshakes.Load()
			client, err := dialRelay(t, relaying, cluster.Client, password)
			require.NoError(t, err)
			requireSelectOne(t, client)
			time.Sleep(2 * timeout)
			requireSelectOne(t, client)

			require.Equal(t, cluster.Serving.Leaf(), client.leaf)
			require.NotEqual(t, cluster.Relaying.Leaf(), client.leaf)
			require.Equal(t, handshakes+1, cluster.Serving.Handshakes.Load())
			require.Zero(t, cluster.Relaying.Handshakes.Load())
			require.Empty(t, relayingCerts)
		})
	}
}

func TestL4Relay_MySQL_ServingNodeSeesClientCertificate(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, nil)
	relaying, _ := startRelayNode(t, cluster.Relaying)
	serving, certs := startRelayNode(t, cluster.Serving)

	client, err := dialRelay(t, relaying, cluster.Client, "")
	require.NoError(t, err)
	seen := <-cluster.Serving.Clients
	require.Equal(t, cluster.Client.Certificates[0].Certificate[0], seen.Cert)
	require.Equal(t, client.addr, seen.RemoteAddr)
	require.Equal(t, seen.Cert, <-certs, "the listener authenticates another certificate")

	// A client that comes to the serving node itself is under its own decision,
	// which refuses; the relayed one was not asked about again.
	handshakes := cluster.Serving.Handshakes.Load()
	_, err = dialRelay(t, serving, cluster.Client, "")
	require.Error(t, err)
	require.Equal(t, handshakes, cluster.Serving.Handshakes.Load())
	requireSelectOne(t, client)
}

func TestL4Relay_MySQL_ClientWithoutTLSHandledLocally(t *testing.T) {
	// The decision refuses every client it is asked about.
	cluster := sqltest.NewRelayCluster(t, &l4relay.Decision{})

	t.Run("refused by the listener", func(t *testing.T) {
		addr, _ := startRelayNode(t, cluster.Relaying)
		client, err := dialRelay(t, addr, nil, "")
		if err == nil {
			err = client.PingContext(t.Context())
		}
		require.Error(t, err)
	})
	t.Run("served by the listener", func(t *testing.T) {
		addr, _ := startRelayNode(t, cluster.Relaying, WithAuthMiddleware(nil))
		client, err := dialRelay(t, addr, nil, "")
		require.NoError(t, err)
		requireSelectOne(t, client)
	})
	require.Zero(t, cluster.Relaying.Handshakes.Load())
}

// TestL4Relay_MySQL_LocalTenant proves a client of a tenant this node serves
// reaches the node's own TLS.
func TestL4Relay_MySQL_LocalTenant(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, &l4relay.Decision{Local: true})
	addr, certs := startRelayNode(t, cluster.Relaying)
	client, err := dialRelay(t, addr, cluster.Client, "secret")
	require.NoError(t, err)
	requireSelectOne(t, client)
	require.Equal(t, cluster.Client.Certificates[0].Certificate[0], <-certs)
	require.Equal(t, int32(1), cluster.Relaying.Handshakes.Load())
}
