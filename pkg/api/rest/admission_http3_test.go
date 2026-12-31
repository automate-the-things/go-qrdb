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
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// TestIntegration_PreHandshakeAdmission_HTTP3: an address the check refuses
// gets no TLS handshake -- the server never reads a ClientHello from it -- and
// an address it admits is served, on a node's REST server and on the one it
// runs while sealed. The per-peer connection cap is set as well, so both
// apply to one listener.
func TestIntegration_PreHandshakeAdmission_HTTP3(t *testing.T) {
	for name, build := range map[string]func(opts ...ServerOption) *Server{
		"serving": func(opts ...ServerOption) *Server {
			return NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", opts...)
		},
		"sealed": func(opts ...ServerOption) *Server {
			return NewSealedWindowServer("127.0.0.1:0", &mockBarrierService{}, nil, nil, newFakeSealed(true), opts...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			refused, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			t.Cleanup(func() { _ = refused.Close() })

			tlsCfg, pool := generateTestTLSConfig(t)
			var hellos atomic.Int64
			tlsCfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				if _, udp := hello.Conn.RemoteAddr().(*net.UDPAddr); udp {
					hellos.Add(1)
				}
				return nil, nil
			}
			srv := build(
				WithTLS(tlsCfg),
				WithMaxConnsPerPeer(1),
				WithPreHandshakeAdmission(func(remote net.Addr) error {
					if remote.String() == refused.LocalAddr().String() {
						return errors.New("refused by the check")
					}
					return nil
				}),
			)
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(srv.Stop)

			addr := srv.http3Conn.LocalAddr()
			clientCfg := &tls.Config{RootCAs: pool, NextProtos: []string{http3.NextProtoH3}, MinVersion: tls.VersionTLS13}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err = quicgo.Dial(ctx, refused, addr, clientCfg, &quicgo.Config{})
			var transportErr *quicgo.TransportError
			if !errors.As(err, &transportErr) || transportErr.ErrorCode != quicgo.ConnectionRefused {
				t.Fatalf("dial from the refused address = %v, want CONNECTION_REFUSED", err)
			}
			if n := hellos.Load(); n != 0 {
				t.Fatalf("the server read %d ClientHellos from a refused address, want none", n)
			}

			tr := &http3.Transport{TLSClientConfig: clientCfg}
			t.Cleanup(func() { _ = tr.Close() })
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr.String()+"/health", nil)
			if err != nil {
				t.Fatalf("build the request: %v", err)
			}
			resp, err := tr.RoundTrip(req)
			if err != nil {
				t.Fatalf("request from an admitted address: %v", err)
			}
			_ = resp.Body.Close()
			if n := hellos.Load(); n != 1 {
				t.Fatalf("ClientHellos after one admitted connection = %d, want 1", n)
			}
		})
	}
}
