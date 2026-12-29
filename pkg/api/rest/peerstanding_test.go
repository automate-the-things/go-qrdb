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

package rest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// endingConn reports when its reader, which an HTTP client always keeps, finds
// the connection ended.
type endingConn struct {
	net.Conn
	once  sync.Once
	ended chan struct{}
}

func (c *endingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		c.once.Do(func() { close(c.ended) })
	}
	return n, err
}

func TestServer_PeerConnectionTrackedAndClosed(t *testing.T) {
	for _, proto := range []string{"HTTP/2.0", "HTTP/1.1"} {
		t.Run(proto, func(t *testing.T) {
			reg := peerstanding.NewRegistry()
			serverCfg, pool := generateTestTLSConfig(t)
			serverCfg.ClientAuth = tls.RequireAnyClientCert
			serverCfg = tlstest.Rebuild(t, serverCfg)
			srv := NewServer(&mockKVService{}, &mockAdminService{}, dualStackAddr(t), WithTLS(serverCfg), WithPeerStanding(reg))
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(srv.Stop)

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			// newPeer returns a peer's request, which reports whether it
			// reused the peer's open connection.
			newPeer := func() (get func() (reused bool), ended <-chan struct{}, thumbprint string) {
				cert := selfSignedClientCert(t)
				leaf, err := x509.ParseCertificate(cert.Certificate[0])
				if err != nil {
					t.Fatalf("parse certificate: %v", err)
				}
				connEnded := make(chan struct{})
				tr := &http.Transport{
					ForceAttemptHTTP2: proto == "HTTP/2.0",
					TLSClientConfig: &tls.Config{
						Certificates: []tls.Certificate{cert},
						RootCAs:      pool,
						ServerName:   "localhost",
						MinVersion:   tls.VersionTLS13,
					},
					DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
						conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
						if err != nil {
							return nil, err
						}
						return &endingConn{Conn: conn, ended: connEnded}, nil
					},
				}
				t.Cleanup(tr.CloseIdleConnections)
				return func() (reused bool) {
					t.Helper()
					trace := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
						GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
					})
					req, err := http.NewRequestWithContext(trace, http.MethodGet, "https://"+srv.Addr()+"/health", http.NoBody)
					if err != nil {
						t.Fatalf("new request: %v", err)
					}
					resp, err := (&http.Client{Transport: tr}).Do(req)
					if err != nil {
						t.Fatalf("GET /health: %v", err)
					}
					_, readErr := io.Copy(io.Discard, resp.Body)
					if err := errors.Join(readErr, resp.Body.Close()); err != nil {
						t.Fatalf("read body: %v", err)
					}
					if resp.StatusCode != http.StatusOK || resp.Proto != proto {
						t.Fatalf("GET /health = %d over %s, want 200 over %s", resp.StatusCode, resp.Proto, proto)
					}
					return reused
				}, connEnded, user.ComputeSPKIThumbprint(leaf)
			}

			getLost, lostEnded, lostThumbprint := newPeer()
			getKept, _, _ := newPeer()
			getLost()
			getKept()

			if err := reg.Close(lostThumbprint, errors.New("peer lost its standing")); err != nil {
				t.Fatalf("Close: %v", err)
			}
			select {
			case <-lostEnded:
			case <-ctx.Done():
				t.Fatal("the closed peer's connection is still open")
			}
			if !getKept() {
				t.Fatal("the other peer's connection did not stay open")
			}
		})
	}
}
