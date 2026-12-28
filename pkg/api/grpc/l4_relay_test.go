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

package grpc

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

const (
	l4RelayTestTrustDomain = "cluster.test"
	l4RelayTestWait        = 20 * time.Second
	l4RelayEchoMethod      = "/l4relay.test.Echo/Echo"
)

// l4RelayEcho is a module with one bidirectional stream. It returns every
// message and reports the peer of each stream.
type l4RelayEcho struct {
	apimodule.BaseModule
	peers chan *peer.Peer
}

func (*l4RelayEcho) Name() string { return "l4relay-echo" }

func (*l4RelayEcho) PublicGRPCMethods() []string { return []string{l4RelayEchoMethod} }

func (m *l4RelayEcho) RegisterGRPC(reg grpc.ServiceRegistrar) {
	reg.RegisterService(&grpc.ServiceDesc{
		ServiceName: "l4relay.test.Echo",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName: "Echo", ClientStreams: true, ServerStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				p, _ := peer.FromContext(stream.Context())
				m.peers <- p
				for {
					var msg wrapperspb.BytesValue
					if err := stream.RecvMsg(&msg); err != nil {
						if err == io.EOF {
							return nil
						}
						return err
					}
					if err := stream.SendMsg(&msg); err != nil {
						return err
					}
				}
			},
		}},
	}, m)
}

// l4RelayNode is one node: a gRPC server, and the REST server its tunnels
// arrive at, with cluster TLS and one relay.
type l4RelayNode struct {
	grpc *Server
	rest *rest.Server
	// leaf is the certificate the node's listeners present.
	leaf []byte
	// handshakes counts the connections the gRPC listener's own TLS was handed.
	handshakes atomic.Int32
	echo       *l4RelayEcho
}

// l4RelayDecision decides one way for every name.
type l4RelayDecision l4relay.Decision

func (d l4RelayDecision) Decide(context.Context, string) l4relay.Decision {
	return l4relay.Decision(d)
}

func l4RelayCA(t *testing.T) (issue func(id string) tls.Certificate, pool *x509.CertPool) {
	t.Helper()
	_, _, caCert, caKey, err := clustertls.GenerateCA(clustertls.CAValidity)
	require.NoError(t, err)
	pool = x509.NewCertPool()
	pool.AddCert(caCert)
	return func(id string) tls.Certificate {
		certPEM, keyPEM, err := clustertls.GenerateNodeCert(caCert, caKey, clustertls.NodeValidity,
			spiffe.NodeURI(l4RelayTestTrustDomain, id))
		require.NoError(t, err)
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		require.NoError(t, err)
		return cert
	}, pool
}

func startL4RelayNode(t *testing.T, cert tls.Certificate, pool *x509.CertPool, decider l4relay.Decider, opts ...ServerOption) *l4RelayNode {
	t.Helper()
	node := &l4RelayNode{leaf: cert.Certificate[0], echo: &l4RelayEcho{peers: make(chan *peer.Peer, 16)}}
	relay := &l4relay.Server{ClusterCAs: pool, TrustDomain: l4RelayTestTrustDomain, Decider: decider}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		MinVersion:   tls.VersionTLS13,
	}
	node.rest = rest.NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		rest.WithTLS(cfg.Clone()), rest.WithL4Relay(relay))
	require.NoError(t, node.rest.Start())
	t.Cleanup(node.rest.Stop)

	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		node.handshakes.Add(1)
		return nil, nil
	}
	node.grpc = NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", append([]ServerOption{
		WithTLS(cfg), WithL4Relay(relay), WithServiceModules([]apimodule.ServiceModule{node.echo}),
	}, opts...)...)
	require.NoError(t, node.grpc.Start())
	t.Cleanup(node.grpc.Stop)
	return node
}

// l4RelayClient is a gRPC client with a certificate of its own.
type l4RelayClient struct {
	*grpc.ClientConn
	leaf []byte
	// mu guards localAddr, the client's end of its last connection.
	mu        sync.Mutex
	localAddr string
}

func newL4RelayClient(t *testing.T, addr string, cert tls.Certificate, pool *x509.CertPool) *l4RelayClient {
	t.Helper()
	client := &l4RelayClient{leaf: cert.Certificate[0]}
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{cert}, RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13,
		})),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err == nil {
				client.mu.Lock()
				client.localAddr = conn.LocalAddr().String()
				client.mu.Unlock()
			}
			return conn, err
		}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client.ClientConn = conn
	return client
}

func (c *l4RelayClient) addr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.localAddr
}

// open starts an echo stream and passes one message each way.
func (c *l4RelayClient) open(t *testing.T) grpc.ClientStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), l4RelayTestWait)
	t.Cleanup(cancel)
	stream, err := c.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, l4RelayEchoMethod)
	require.NoError(t, err)
	l4RelayEchoes(t, stream, []byte("first"))
	return stream
}

func l4RelayEchoes(t *testing.T, stream grpc.ClientStream, payload []byte) {
	t.Helper()
	require.NoError(t, stream.SendMsg(wrapperspb.Bytes(payload)))
	var got wrapperspb.BytesValue
	require.NoError(t, stream.RecvMsg(&got))
	require.True(t, bytes.Equal(payload, got.GetValue()), "the message came back changed")
}

// startL4RelayPair starts a serving node, whose own decider would refuse the
// client, a node that relays every client to it, and a client of that node.
func startL4RelayPair(t *testing.T) (relaying, serving *l4RelayNode, client *l4RelayClient) {
	t.Helper()
	issue, pool := l4RelayCA(t)
	serving = startL4RelayNode(t, issue("node-1"), pool, l4RelayDecision{}, WithMaxConnsPerPeer(8))
	relaying = startL4RelayNode(t, issue("node-2"), pool, l4RelayDecision{
		Tenant: "acme", Nodes: []string{serving.rest.Addr()},
	})
	return relaying, serving, newL4RelayClient(t, relaying.grpc.Addr(), issue("client"), pool)
}

// TestL4Relay_GRPC_ServingNodeSeesClientCertificate pins that a handler of the
// serving node sees a relayed client's own certificate and address.
func TestL4Relay_GRPC_ServingNodeSeesClientCertificate(t *testing.T) {
	relaying, serving, client := startL4RelayPair(t)
	client.open(t)
	seen := <-serving.echo.peers
	info, ok := seen.AuthInfo.(credentials.TLSInfo)
	require.True(t, ok, "auth info is %T", seen.AuthInfo)
	require.NotEmpty(t, info.State.PeerCertificates)
	assert.Equal(t, client.leaf, info.State.PeerCertificates[0].Raw)
	assert.Equal(t, client.addr(), seen.Addr.String())
	assert.Empty(t, relaying.echo.peers, "the relaying node served nothing")
}

// TestL4Relay_GRPC_RelayTerminatesNoTLS pins that the client's TLS ends at the
// serving node: the client is shown that node's certificate, and the relaying
// node's own TLS is handed no connection.
func TestL4Relay_GRPC_RelayTerminatesNoTLS(t *testing.T) {
	relaying, serving, client := startL4RelayPair(t)
	stream := client.open(t)
	server, ok := peer.FromContext(stream.Context())
	require.True(t, ok)
	info, ok := server.AuthInfo.(credentials.TLSInfo)
	require.True(t, ok, "auth info is %T", server.AuthInfo)
	assert.Equal(t, serving.leaf, info.State.PeerCertificates[0].Raw)
	assert.Zero(t, relaying.handshakes.Load())
	assert.EqualValues(t, 1, serving.handshakes.Load())
}

// TestL4Relay_GRPC_StreamSurvivesRelay pins that one stream goes on through the
// relay for messages larger than a TLS record and a flow-control window, for a
// second stream beside it, and after a pause.
func TestL4Relay_GRPC_StreamSurvivesRelay(t *testing.T) {
	_, serving, client := startL4RelayPair(t)
	stream, beside := client.open(t), client.open(t)
	for _, size := range []int{1, 16 << 10, 1 << 20, 3 << 20} {
		l4RelayEchoes(t, stream, bytes.Repeat([]byte{byte(size >> 10)}, size))
		l4RelayEchoes(t, beside, []byte("beside"))
	}
	time.Sleep(500 * time.Millisecond)
	l4RelayEchoes(t, stream, []byte("after a pause"))
	require.NoError(t, stream.CloseSend())
	require.ErrorIs(t, stream.RecvMsg(&wrapperspb.BytesValue{}), io.EOF)
	assert.EqualValues(t, 1, serving.handshakes.Load(), "both streams on one connection")
}

// TestL4Relay_GRPC_StopEndsRelays pins that Stop of the relaying node's server
// ends a relayed connection.
func TestL4Relay_GRPC_StopEndsRelays(t *testing.T) {
	relaying, _, client := startL4RelayPair(t)
	stream := client.open(t)
	relaying.grpc.Stop()
	require.Equal(t, codes.Unavailable, status.Code(stream.RecvMsg(&wrapperspb.BytesValue{})))
}

// TestL4Relay_GRPC_RefusedNameGetsAlert pins that a client whose server name
// belongs to no tenant is refused with no TLS ended here.
func TestL4Relay_GRPC_RefusedNameGetsAlert(t *testing.T) {
	issue, pool := l4RelayCA(t)
	node := startL4RelayNode(t, issue("node-1"), pool, l4RelayDecision{})
	client := newL4RelayClient(t, node.grpc.Addr(), issue("client"), pool)
	stream, err := client.NewStream(t.Context(), &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, l4RelayEchoMethod)
	if err == nil {
		err = stream.RecvMsg(&wrapperspb.BytesValue{})
	}
	require.ErrorContains(t, err, "unrecognized name")
	assert.Zero(t, node.handshakes.Load())
}
