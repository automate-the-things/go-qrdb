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

package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
)

// TestIntegration_PreHandshakeAdmission: an address the check refuses gets no
// TLS handshake -- the server never reads a ClientHello from it -- and an
// address it admits is served. The per-peer connection cap is set as well, so
// both apply to one listener.
func TestIntegration_PreHandshakeAdmission(t *testing.T) {
	refused, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = refused.Close() })

	bundle := generateIntegrationTLS(t)
	var hellos atomic.Int64
	bundle.serverCfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		hellos.Add(1)
		return nil, nil
	}
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(bundle.serverCfg),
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

	addr, err := net.ResolveUDPAddr("udp", srv.Addr())
	if err != nil {
		t.Fatalf("resolve %s: %v", srv.Addr(), err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = quicgo.Dial(ctx, refused, addr, bundle.clientCfg, &quicgo.Config{})
	var transportErr *quicgo.TransportError
	if !errors.As(err, &transportErr) || transportErr.ErrorCode != quicgo.ConnectionRefused {
		t.Fatalf("dial from the refused address = %v, want CONNECTION_REFUSED", err)
	}
	if n := hellos.Load(); n != 0 {
		t.Fatalf("the server read %d ClientHellos from a refused address, want none", n)
	}

	env := &integrationEnv{srv: srv, clientCfg: bundle.clientCfg}
	if _, status, _ := roundTrip(t, env.dialServer(t), "admin.Health", 1, nil); status != wire.StatusOK {
		t.Fatalf("request from an admitted address: status %d, want %d", status, wire.StatusOK)
	}
	if n := hellos.Load(); n != 1 {
		t.Fatalf("ClientHellos after one admitted connection = %d, want 1", n)
	}
}
