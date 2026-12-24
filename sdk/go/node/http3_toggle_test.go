// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !integration

package node

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// newHTTP3ToggleNode starts a standalone node serving REST over TLS on a
// free loopback port, with nodeOpts applied, and returns the node and the CA
// that signed its certificate.
func newHTTP3ToggleNode(t *testing.T, nodeOpts ...NodeOption) (*Node, *qrdbdharness.CA) {
	t.Helper()
	certDir := t.TempDir()
	ca, err := qrdbdharness.NewCA(certDir)
	require.NoError(t, err)
	serverKP, err := ca.Issue(certDir, qrdbdharness.WithSubject("node", ""), qrdbdharness.WithServerAuth())
	require.NoError(t, err)
	serverCert, err := serverKP.TLSCertificate()
	require.NoError(t, err)
	tlsCfg := tlstest.Listener(t, nil, tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.NoClientCert,
	})

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = true
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)
	cfg.Auth = qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}

	n, err := NewStandaloneNode(context.Background(), cfg, []server.ServerOption{server.WithTLS(tlsCfg)}, nodeOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	return n, ca
}

// restAltSvc does a TLS GET of /status on addr and returns the response's
// Alt-Svc header.
func restAltSvc(t *testing.T, addr string, ca *qrdbdharness.CA) string {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: ca.Pool, MinVersion: tls.VersionTLS13}}}
	t.Cleanup(client.CloseIdleConnections)
	resp, err := client.Get("https://" + addr + "/status")
	require.NoError(t, err)
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	return resp.Header.Get("Alt-Svc")
}

// TestNode_WithHTTP3False_RESTIsTCPOnly pins node.WithHTTP3(false): the REST
// port answers over TLS without Alt-Svc, and no UDP socket holds the port
// while the node runs.
func TestNode_WithHTTP3False_RESTIsTCPOnly(t *testing.T) {
	n, ca := newHTTP3ToggleNode(t, WithHTTP3(false))
	addr := n.Server().RESTAddr()
	require.NotEmpty(t, addr)

	assert.Empty(t, restAltSvc(t, addr, ca), "WithHTTP3(false) must send no Alt-Svc")

	pc, err := net.ListenPacket("udp", addr)
	require.NoError(t, err, "WithHTTP3(false) must leave the REST port's UDP twin free")
	require.NoError(t, pc.Close())
}

// TestNode_DefaultServesHTTP3 pins the default: without WithHTTP3 the REST
// port advertises HTTP/3 on its own port and holds the UDP twin.
func TestNode_DefaultServesHTTP3(t *testing.T) {
	n, ca := newHTTP3ToggleNode(t)
	addr := n.Server().RESTAddr()
	require.NotEmpty(t, addr)
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)

	altSvc := restAltSvc(t, addr, ca)
	assert.True(t, strings.HasPrefix(altSvc, `h3=":`+port+`"`), "Alt-Svc = %q, want h3 on port %s", altSvc, port)

	pc, err := net.ListenPacket("udp", addr)
	if err == nil {
		_ = pc.Close()
	}
	require.Error(t, err, "the default node must hold the REST port's UDP twin for HTTP/3")
}
