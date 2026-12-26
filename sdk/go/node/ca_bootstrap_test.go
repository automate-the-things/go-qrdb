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
//go:build !integration

package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// bootstrapNode boots a standalone node serving REST over TCP and HTTP/3 on
// pre-bound sockets -- the two transports that serve /v1/ca/bootstrap -- with
// extra server options, and returns its REST address and the client trust.
func bootstrapNode(t *testing.T, extra ...server.ServerOption) (string, *x509.CertPool, error) {
	t.Helper()
	tlsCfg, pool := preboundServerTLS(t)
	restLn, h3, err := netport.ListenPair("127.0.0.1:0")
	require.NoError(t, err, "bind the REST listener and HTTP/3 on one port")
	cfg := preboundNodeConfig(t)
	cfg.Protocols.GRPC = false
	opts := append([]server.ServerOption{
		server.WithTLS(tlsCfg),
		server.WithRESTListener(restLn),
		server.WithRESTPacketConn(h3),
	}, extra...)
	n, err := NewStandaloneNode(context.Background(), cfg, opts)
	if err != nil {
		return "", nil, err
	}
	t.Cleanup(func() { _ = n.Close() })
	return restLn.Addr().String(), pool, nil
}

// bootstrapGet fetches /v1/ca/bootstrap without a client certificate over
// HTTPS (h3=false) or HTTP/3 (h3=true).
func bootstrapGet(t *testing.T, pool *x509.CertPool, addr string, h3 bool) (int, []byte) {
	t.Helper()
	tlsCfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	var rt http.RoundTripper = &http.Transport{TLSClientConfig: tlsCfg}
	if h3 {
		h3rt := &http3.Transport{TLSClientConfig: tlsCfg}
		t.Cleanup(func() { _ = h3rt.Close() })
		rt = h3rt
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: rt}
	resp, err := client.Get("https://" + addr + "/v1/ca/bootstrap")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, body
}

// TestBootstrapCABundle_HostBundleServedOnEveryBootstrapTransport: a host's
// bundle supplied through sdkserver.WithBootstrapCABundle is what an unauthenticated
// client fetches over REST and over HTTP/3. qrdb owns the route; the host
// supplies only the data.
func TestBootstrapCABundle_HostBundleServedOnEveryBootstrapTransport(t *testing.T) {
	hostCA, err := qrdbdharness.NewCA(t.TempDir())
	require.NoError(t, err)
	addr, pool, err := bootstrapNode(t, sdkserver.WithBootstrapCABundle(func(context.Context) ([]byte, error) {
		return hostCA.CertPEM, nil
	}))
	require.NoError(t, err)
	for name, h3 := range map[string]bool{"https": false, "http3": true} {
		code, body := bootstrapGet(t, pool, addr, h3)
		require.Equal(t, http.StatusOK, code, "%s: %s", name, body)
		require.Equal(t, string(hostCA.CertPEM), string(body), "%s served another bundle", name)
	}
}

// TestBootstrapCABundle_UnconfiguredPathIsNotRegistered: with neither qrdb's
// cluster CA nor a host bundle, the path is not registered on either
// transport.
func TestBootstrapCABundle_UnconfiguredPathIsNotRegistered(t *testing.T) {
	addr, pool, err := bootstrapNode(t)
	require.NoError(t, err)
	for name, h3 := range map[string]bool{"https": false, "http3": true} {
		code, _ := bootstrapGet(t, pool, addr, h3)
		require.Equal(t, http.StatusNotFound, code, "%s", name)
	}
}

// TestBootstrapCABundle_ConflictIsRefused: qrdb's cluster CA and a host bundle
// together refuse the node with the typed error; neither is picked.
func TestBootstrapCABundle_ConflictIsRefused(t *testing.T) {
	clusterCA, err := qrdbdharness.NewCA(t.TempDir())
	require.NoError(t, err)
	_, _, err = bootstrapNode(t,
		server.WithCABootstrap(clusterCA.CertPEM),
		sdkserver.WithBootstrapCABundle(func(context.Context) ([]byte, error) { return clusterCA.CertPEM, nil }))
	var conflict *sdkserver.CABootstrapConflictError
	require.True(t, errors.As(err, &conflict), "err = %T (%v), want *sdkserver.CABootstrapConflictError", err, err)
}
