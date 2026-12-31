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

//go:build qrdb_sql

package sqlrelay

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// sslRequest is what a PostgreSQL client sends to start TLS.
var sslRequest = []byte{0, 0, 0, 8, 4, 210, 22, 47}

func listenTCP(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func listen(t *testing.T, node *sqltest.RelayNode, ln net.Listener) net.Listener {
	t.Helper()
	l := Listen(node.Relay, ln, "pgsql", node.TLS)
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func dial(t *testing.T, addr net.Addr) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))
	return conn
}

// startTLS starts a PostgreSQL client's TLS on conn.
func startTLS(t *testing.T, conn net.Conn, cfg *tls.Config) *tls.Conn {
	t.Helper()
	_, err := conn.Write(sslRequest)
	require.NoError(t, err)
	reply := make([]byte, 1)
	_, err = io.ReadFull(conn, reply)
	require.NoError(t, err)
	require.Equal(t, "S", string(reply))
	return tls.Client(conn, cfg)
}

// serveTLS accepts one connection from l as a PostgreSQL server does, and
// echoes what its client sends.
func serveTLS(l net.Listener, cfg *tls.Config) error {
	conn, err := l.Accept()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.ReadFull(conn, make([]byte, len(sslRequest))); err != nil {
		return err
	}
	if _, err := conn.Write([]byte("S")); err != nil {
		return err
	}
	tlsConn := tls.Server(conn, cfg)
	_, err = io.Copy(tlsConn, tlsConn)
	return err
}

func TestListen_AcceptsOwnAndRelayed(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, nil)
	ln := listenTCP(t)
	relaying := listen(t, cluster.Relaying, ln)
	serving := listen(t, cluster.Serving, listenTCP(t))
	require.Equal(t, ln.Addr(), relaying.Addr())

	served := make(chan error, 1)
	go func() { served <- serveTLS(serving, cluster.Serving.TLS) }()
	client := startTLS(t, dial(t, relaying.Addr()), cluster.Client)
	_, err := client.Write([]byte("ping"))
	require.NoError(t, err)
	got := make([]byte, 4)
	_, err = io.ReadFull(client, got)
	require.NoError(t, err)
	require.Equal(t, "ping", string(got))
	require.Equal(t, cluster.Serving.Leaf(), client.ConnectionState().PeerCertificates[0].Raw)

	// A client that starts no TLS is the node's own.
	plain := []byte{0, 0, 0, 8, 0, 3, 0, 0}
	_, err = dial(t, relaying.Addr()).Write(plain)
	require.NoError(t, err)
	conn, err := relaying.Accept()
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	read := make([]byte, len(plain))
	_, err = io.ReadFull(conn, read)
	require.NoError(t, err)
	require.Equal(t, plain, read)

	// Closing the listener ends what it relays, not what it accepted.
	require.NoError(t, relaying.Close())
	require.NoError(t, relaying.Close())
	_, err = client.Read(got)
	require.Error(t, err)
	require.NoError(t, <-served)
	_, err = conn.Write(plain)
	require.NoError(t, err)
	_, err = relaying.Accept()
	require.ErrorIs(t, err, net.ErrClosed)
}

// TestListen_OwnListenerClosed proves a server does not go on with relayed
// connections alone.
func TestListen_OwnListenerClosed(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, nil)
	ln := listenTCP(t)
	l := listen(t, cluster.Relaying, ln)
	require.NoError(t, ln.Close())
	_, err := l.Accept()
	require.ErrorIs(t, err, net.ErrClosed)
}

// failingListener fails its first Accept.
type failingListener struct {
	net.Listener
	err chan error
}

func (l *failingListener) Accept() (net.Conn, error) {
	select {
	case err := <-l.err:
		return nil, err
	default:
		return l.Listener.Accept()
	}
}

func TestListen_PassesOnErrors(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, &l4relay.Decision{})
	failure := errors.New("too many open files")
	ln := &failingListener{Listener: listenTCP(t), err: make(chan error, 1)}
	ln.err <- failure
	l := listen(t, cluster.Relaying, ln)
	_, err := l.Accept()
	require.ErrorIs(t, err, failure)

	_, err = dial(t, l.Addr()).Write([]byte{0, 0, 0, 8, 0, 3, 0, 0})
	require.NoError(t, err)
	conn, err := l.Accept()
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

// TestListen_ClosesWhatNobodyAccepts proves a connection that waits for an
// Accept when the listener closes is closed with it.
func TestListen_ClosesWhatNobodyAccepts(t *testing.T) {
	client, server := net.Pipe()
	from := &oneConn{conn: make(chan net.Conn, 1)}
	from.conn <- server
	l := &listener{accepted: make(chan accepted), done: make(chan struct{})}
	close(l.done)
	l.run(from)
	_, err := client.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

// oneConn accepts the one connection it is given.
type oneConn struct {
	net.Listener
	conn chan net.Conn
}

func (l *oneConn) Accept() (net.Conn, error) { return <-l.conn, nil }
