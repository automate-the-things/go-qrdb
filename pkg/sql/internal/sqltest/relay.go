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

package sqltest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

const relayTrustDomain = "cluster.test"

// RelayCluster is two nodes that relay connections to a SQL listener, and a
// client, all with certificates of one CA.
type RelayCluster struct {
	// Relaying is the node clients connect to. It relays every client to
	// Serving, or decides as given to NewRelayCluster.
	Relaying *RelayNode
	// Serving is the node that serves the tenant. Its own decision would
	// refuse every client.
	Serving *RelayNode
	// Client is a client's TLS configuration.
	Client *tls.Config
}

// RelayNode is what one node's SQL server is started with.
type RelayNode struct {
	Relay *l4relay.Server
	// TLS is the SQL listener's configuration.
	TLS *tls.Config
	// Handshakes counts the connections whose TLS the listener started.
	Handshakes atomic.Int32
	// Clients carries what the listener's TLS saw of each client.
	Clients chan RelayClient
}

// RelayClient is a client as a listener's TLS sees it.
type RelayClient struct {
	RemoteAddr string
	Cert       []byte
}

// Leaf is the certificate the node's listener presents.
func (n *RelayNode) Leaf() []byte { return n.TLS.Certificates[0].Certificate[0] }

type relayDecision l4relay.Decision

func (d relayDecision) Decide(context.Context, string) l4relay.Decision { return l4relay.Decision(d) }

// NewRelayCluster returns the cluster, with its node-to-node listener running.
// The relaying node decides as decision says, and relays when it is nil.
func NewRelayCluster(t testing.TB, decision *l4relay.Decision) *RelayCluster {
	t.Helper()
	_, _, caCert, caKey, err := clustertls.GenerateCA(clustertls.CAValidity)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	issue := func(id string) tls.Certificate {
		certPEM, keyPEM, err := clustertls.GenerateNodeCert(caCert, caKey, clustertls.NodeValidity,
			spiffe.NodeURI(relayTrustDomain, id))
		require.NoError(t, err)
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		require.NoError(t, err)
		return cert
	}
	node := func(id string, d l4relay.Decision) *RelayNode {
		n := &RelayNode{
			Relay:   &l4relay.Server{ClusterCAs: pool, TrustDomain: relayTrustDomain, Decider: relayDecision(d)},
			Clients: make(chan RelayClient, 16),
		}
		n.TLS = n.listenerTLS(issue(id), pool)
		return n
	}
	serving := node("node-1", l4relay.Decision{})
	if decision == nil {
		decision = &l4relay.Decision{Tenant: "acme", Nodes: []string{serving.serveTunnels(t)}}
	}
	return &RelayCluster{
		Relaying: node("node-2", *decision),
		Serving:  serving,
		Client: &tls.Config{
			Certificates: []tls.Certificate{issue("client")},
			RootCAs:      pool,
			ServerName:   "localhost",
			MinVersion:   tls.VersionTLS13,
		},
	}
}

func (n *RelayNode) listenerTLS(cert tls.Certificate, pool *x509.CertPool) *tls.Config {
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
	perConn := cfg.Clone()
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		n.Handshakes.Add(1)
		c := perConn.Clone()
		c.VerifyConnection = func(cs tls.ConnectionState) error {
			n.Clients <- RelayClient{RemoteAddr: hello.Conn.RemoteAddr().String(), Cert: cs.PeerCertificates[0].Raw}
			return nil
		}
		return c, nil
	}
	return cfg
}

// serveTunnels accepts tunnels for the node's relay, as its REST listener does,
// and returns the address.
func (n *RelayNode) serveTunnels(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	cfg := n.TLS.Clone()
	cfg.GetConfigForClient, cfg.NextProtos = nil, l4relay.Protocols
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = n.Relay.ServeConn(t.Context(), tls.Server(conn, cfg)) }()
		}
	}()
	return ln.Addr().String()
}
