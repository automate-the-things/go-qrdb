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

package l4relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	pgSSL     = []byte{0, 0, 0, 8, 4, 210, 22, 47}
	pgGSS     = []byte{0, 0, 0, 8, 4, 210, 22, 48}
	pgStartup = []byte("\x00\x00\x00\x11\x00\x03\x00\x00user\x00me\x00\x00")

	// mysqlHello is a greeting as far as the relay looks into it: a packet
	// whose payload starts with the protocol version.
	mysqlHello = []byte("\x06\x00\x00\x00\x0a8.0x\x00")
	mysqlError = []byte("\x06\x00\x00\x00\xff\x15\x04no!")
)

// mysqlSSL is a client's SSL request.
func mysqlSSL() []byte {
	p := make([]byte, 36)
	copy(p, []byte{32, 0, 0, 1, 0x05, 0xae, 0x0f, 0, 0, 0, 0, 1, 0xff})
	return p
}

// mysqlCleartext is the start of a client's handshake response without TLS.
func mysqlCleartext() []byte {
	return append([]byte{36, 0, 0, 1, 0x05, 0xa6, 0x0f, 0}, bytes.Repeat([]byte{7}, 32)...)
}

// relaySQL starts a node whose listener for target relays as decider says.
func relaySQL(t *testing.T, ca *testCA, target string, decider Decider) net.Listener {
	t.Helper()
	srv := &Server{ClusterCAs: ca.pool(), TrustDomain: testTrustDomain, Decider: decider}
	ln := srv.Listener(t.Context(), listenTCP(t), target, ca.serverConfig(t))
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func dialRaw(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(testWait)))
	return conn
}

func send(t *testing.T, conn net.Conn, b []byte) {
	t.Helper()
	n, err := conn.Write(b)
	require.NoError(t, err)
	require.Equal(t, len(b), n)
}

func expect(t *testing.T, conn net.Conn, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	_, err := io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// startTLS starts the client's handshake on conn and delivers its outcome.
func startTLS(t *testing.T, ca *testCA, conn net.Conn) (*tls.Conn, <-chan error) {
	t.Helper()
	cfg := ca.dialConfig()
	cfg.ServerName = testName
	client := tls.Client(conn, cfg)
	done := make(chan error, 1)
	go func() { done <- client.HandshakeContext(t.Context()) }()
	return client, done
}

// expectAlert checks that conn carries one fatal TLS alert and ends.
func expectAlert(t *testing.T, conn net.Conn, alert byte) {
	t.Helper()
	got, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, []byte{recordTypeAlert, 3, 3, 0, 2, alertLevelFatal, alert}, got)
}

// expectOverread checks that a read larger than want returns want alone.
func expectOverread(t *testing.T, conn net.Conn, want []byte) {
	t.Helper()
	got := make([]byte, 4096)
	n, err := conn.Read(got)
	require.NoError(t, err)
	require.Equal(t, want, got[:n])
}

// TestSQLPreamble_Pg pins both sides of PostgreSQL's preamble: the relaying
// node answers the client's SSLRequest, the listener that ends the TLS reads
// the same request, and its own answer does not reach the client.
func TestSQLPreamble_Pg(t *testing.T) {
	ca := newTestCA(t)
	serving := &Server{Decider: neverAsked(t)}
	relayed := serving.Relayed("pgsql")
	node := serveTunnels(t, ca, serving)
	remote := always(Decision{Tenant: "acme", Nodes: []string{node}})

	for name, tc := range map[string]struct {
		decider Decider
		accepts func(own net.Listener) net.Listener
	}{
		"relayed":     {remote, func(net.Listener) net.Listener { return relayed }},
		"served here": {always(Decision{Local: true}), func(own net.Listener) net.Listener { return own }},
	} {
		t.Run(name, func(t *testing.T) {
			ln := relaySQL(t, ca, "pgsql", tc.decider)
			raw := dialRaw(t, ln.Addr().String())
			send(t, raw, pgGSS)
			expect(t, raw, []byte{'N'})
			send(t, raw, pgSSL)
			expect(t, raw, []byte{'S'})
			client, handshake := startTLS(t, ca, raw)

			conn := acceptOne(t, tc.accepts(ln))
			assert.Equal(t, raw.LocalAddr().String(), conn.RemoteAddr().String())
			expectOverread(t, conn, pgSSL)
			send(t, conn, []byte{'S'})
			echoOnce(t, tls.Server(conn, ca.serverConfig(t)), client, handshake)
		})
	}

	t.Run("cleartext startup stays here", func(t *testing.T) {
		ln := relaySQL(t, ca, "pgsql", neverAsked(t))
		raw := dialRaw(t, ln.Addr().String())
		send(t, raw, pgStartup)
		conn := acceptOne(t, ln)
		expect(t, conn, pgStartup)
		send(t, conn, []byte("E"))
		expect(t, raw, []byte("E"))
	})

	t.Run("refused", func(t *testing.T) {
		for alert, d := range map[byte]Decision{
			alertUnrecognizedName: {},
			alertInternalError:    {Tenant: "acme"},
		} {
			ln := relaySQL(t, ca, "pgsql", always(d))
			raw := dialRaw(t, ln.Addr().String())
			send(t, raw, pgSSL)
			expect(t, raw, []byte{'S'})
			cfg := ca.dialConfig()
			cfg.ServerName = testName
			go func() { _ = tls.Client(writeOnly{raw}, cfg).HandshakeContext(t.Context()) }()
			expectAlert(t, raw, alert)
		}
	})

	t.Run("client leaves in the preamble", func(t *testing.T) {
		ln := relaySQL(t, ca, "pgsql", neverAsked(t))
		raw := dialRaw(t, ln.Addr().String())
		send(t, raw, pgSSL[:5])
		require.NoError(t, raw.(*net.TCPConn).CloseWrite())
		_, err := raw.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("listener without TLS", func(t *testing.T) {
		conn := replay(pgPreamble{}, discardConn{}, pgSSL)
		n, err := conn.Write(nil)
		require.NoError(t, err)
		require.Zero(t, n)
		_, err = conn.Write([]byte{'N'})
		require.ErrorIs(t, err, errPreambleReply)
	})
}

// writeOnly lets a TLS client send its hello and never read the answer.
type writeOnly struct{ net.Conn }

func (writeOnly) Read([]byte) (int, error) { return 0, io.EOF }

// discardConn is a connection whose writes go nowhere.
type discardConn struct{ net.Conn }

func (discardConn) Write(p []byte) (int, error) { return len(p), nil }

// TestSQLPreamble_MySQL pins both sides of MySQL's preamble: the relaying
// node's listener greets the client, the serving node's listener reads the
// client's SSL request, and its own greeting does not reach the client.
func TestSQLPreamble_MySQL(t *testing.T) {
	ca := newTestCA(t)
	serving := &Server{Decider: neverAsked(t)}
	relayed := serving.Relayed("mysql")
	node := serveTunnels(t, ca, serving)

	t.Run("relayed", func(t *testing.T) {
		ln := relaySQL(t, ca, "mysql", always(Decision{Tenant: "acme", Nodes: []string{node}}))
		raw := dialRaw(t, ln.Addr().String())
		greeter := acceptOne(t, ln)
		send(t, greeter, mysqlHello)
		// The listener's write deadline outlives its greeting.
		require.NoError(t, greeter.SetWriteDeadline(time.Now().Add(50*time.Millisecond)))
		expect(t, raw, mysqlHello)
		time.Sleep(60 * time.Millisecond)
		send(t, raw, mysqlSSL())
		client, handshake := startTLS(t, ca, raw)

		read := make(chan error, 1)
		go func() {
			_, err := greeter.Read(make([]byte, 4))
			read <- err
		}()

		conn := acceptOne(t, relayed)
		assert.Equal(t, raw.LocalAddr().String(), conn.RemoteAddr().String())
		send(t, conn, mysqlHello)
		expectOverread(t, conn, mysqlSSL())
		server := tls.Server(conn, ca.serverConfig(t))
		go func() { _ = server.HandshakeContext(t.Context()) }()

		// For the greeting listener the client is gone, and what it does with
		// the connection no longer reaches the client.
		require.ErrorIs(t, <-read, io.EOF)
		_, err := greeter.Read(make([]byte, 4))
		require.ErrorIs(t, err, io.EOF)
		_, err = greeter.Write(mysqlError)
		require.ErrorIs(t, err, net.ErrClosed)
		require.NoError(t, greeter.Close())
		echoOnce(t, server, client, handshake)
	})

	t.Run("served here", func(t *testing.T) {
		ln := relaySQL(t, ca, "mysql", always(Decision{Local: true}))
		raw := dialRaw(t, ln.Addr().String())
		conn := acceptOne(t, ln)
		send(t, conn, mysqlHello)
		expect(t, raw, mysqlHello)
		send(t, raw, mysqlSSL())
		client, handshake := startTLS(t, ca, raw)
		expectOverread(t, conn, mysqlSSL())
		echoOnce(t, tls.Server(conn, ca.serverConfig(t)), client, handshake)
	})

	t.Run("cleartext login stays here", func(t *testing.T) {
		ln := relaySQL(t, ca, "mysql", neverAsked(t))
		raw := dialRaw(t, ln.Addr().String())
		conn := acceptOne(t, ln)
		send(t, raw, mysqlCleartext())
		expect(t, conn, mysqlCleartext())
	})

	t.Run("refused", func(t *testing.T) {
		ln := relaySQL(t, ca, "mysql", always(Decision{}))
		raw := dialRaw(t, ln.Addr().String())
		conn := acceptOne(t, ln)
		send(t, raw, mysqlSSL())
		cfg := ca.dialConfig()
		cfg.ServerName = testName
		go func() { _ = tls.Client(writeOnly{raw}, cfg).HandshakeContext(t.Context()) }()
		read := make(chan error, 1)
		go func() {
			_, err := conn.Read(make([]byte, 4))
			read <- err
		}()
		expectAlert(t, raw, alertUnrecognizedName)
		require.ErrorIs(t, <-read, io.EOF)
	})

	t.Run("client leaves in the preamble", func(t *testing.T) {
		for _, sent := range [][]byte{nil, mysqlSSL()[:20]} {
			ln := relaySQL(t, ca, "mysql", neverAsked(t))
			raw := dialRaw(t, ln.Addr().String())
			conn := acceptOne(t, ln)
			send(t, raw, sent)
			require.NoError(t, raw.Close())
			_, err := conn.Read(make([]byte, 4))
			require.ErrorIs(t, err, io.EOF)
		}
	})

	t.Run("listener refuses", func(t *testing.T) {
		for _, reply := range [][]byte{mysqlError, {0, 0, 0, 0, 10}} {
			_, err := replay(mysqlPreamble{}, discardConn{}, mysqlSSL()).Write(reply)
			require.ErrorIs(t, err, errPreambleReply)
		}
	})
}

// TestSQLPreamble_ServingNodeWantsIt pins that a tunnel to a SQL listener is
// refused unless its header carries a client's request for TLS: the listener
// would otherwise take a relayed client in the clear.
func TestSQLPreamble_ServingNodeWantsIt(t *testing.T) {
	for target, sent := range map[string][][]byte{
		"pgsql": {nil, pgStartup, pgGSS, pgSSL[:7]},
		"mysql": {nil, mysqlCleartext(), mysqlSSL()[:35]},
	} {
		srv := &Server{}
		_ = srv.Relayed(target)
		for _, preamble := range sent {
			err := srv.deliver(t.Context(), Header{Target: target, Preamble: preamble}, nil)
			require.ErrorIs(t, err, errNoPreamble, "%s %x", target, preamble)
		}
	}
}

// scriptConn is a client that has sent everything it will.
type scriptConn struct {
	net.Conn
	in *bytes.Reader
}

func (c scriptConn) Read(p []byte) (int, error)     { return c.in.Read(p) }
func (scriptConn) Write(p []byte) (int, error)      { return len(p), nil }
func (scriptConn) SetDeadline(time.Time) error      { return nil }
func (scriptConn) SetWriteDeadline(time.Time) error { return nil }

// FuzzSQLPreamble gives the relaying node's side any bytes from a client: what
// it hands on is what the client sent, bar PostgreSQL requests it answered
// itself, and it relays only what the serving node's side accepts. The filter
// on the serving node's side gives one result however its input is cut.
func FuzzSQLPreamble(f *testing.F) {
	for _, seed := range [][]byte{nil, pgSSL, pgGSS, append(bytes.Clone(pgGSS), pgSSL...), pgStartup, mysqlSSL(), mysqlCleartext(), mysqlHello, mysqlError} {
		f.Add(seed, uint8(3))
	}
	f.Fuzz(func(t *testing.T, data []byte, cut uint8) {
		for target, p := range preambles {
			in := bytes.NewReader(data)
			sent, startsTLS, err := readPreamble(p, scriptConn{in: in})
			if err == nil {
				rest := data[len(data)-in.Len():]
				if whole := append(bytes.Clone(sent), rest...); !bytes.HasSuffix(data, whole) {
					t.Fatalf("%s: %x became %x", target, data, whole)
				}
				if startsTLS != p.startsTLS(sent) {
					t.Fatalf("%s: the two sides disagree on %x", target, sent)
				}
			}

			whole, wholeErr := skipAll(p, data, len(data))
			parts, partsErr := skipAll(p, data, int(cut)+1)
			if !errors.Is(partsErr, wholeErr) || !bytes.Equal(whole, parts) {
				t.Fatalf("%s: %x gives %x, %v whole and %x, %v in parts", target, data, whole, wholeErr, parts, partsErr)
			}
		}
	})
}

// skipAll writes data through p's filter, size bytes at a time, and returns
// what came through.
func skipAll(p preamble, data []byte, size int) ([]byte, error) {
	var out recordConn
	conn := replay(p, &out, nil)
	for len(data) > 0 {
		n, err := conn.Write(data[:min(size, len(data))])
		if err != nil {
			return nil, err
		}
		data = data[n:]
	}
	return out.Bytes(), nil
}

// recordConn keeps what is written to it.
type recordConn struct {
	net.Conn
	bytes.Buffer
}

func (c *recordConn) Read(p []byte) (int, error)  { return c.Buffer.Read(p) }
func (c *recordConn) Write(p []byte) (int, error) { return c.Buffer.Write(p) }

// TestSQLPreamble_StopsWithTheListener pins that a client in its preamble does
// not outlive the listener's context.
func TestSQLPreamble_StopsWithTheListener(t *testing.T) {
	ca := newTestCA(t)
	ctx, cancel := context.WithCancel(t.Context())
	srv := &Server{ClusterCAs: ca.pool(), TrustDomain: testTrustDomain, Decider: neverAsked(t)}
	ln := srv.Listener(ctx, listenTCP(t), "pgsql", ca.serverConfig(t))
	raw := dialRaw(t, ln.Addr().String())
	send(t, raw, pgSSL)
	expect(t, raw, []byte{'S'})
	cancel()
	_, err := raw.Read(make([]byte, 1))
	require.Error(t, err)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}
