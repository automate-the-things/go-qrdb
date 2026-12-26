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

package unix

import (
	"context"
	"crypto/tls"
	"net"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// TestBarrierSecret_RequiresTLS: a Unix socket is plaintext unless TLS is
// configured, so a barrier secret is never sent over one without TLS, is sent
// over one with TLS, and a request without a secret is still sent over a
// plaintext socket -- the SO PIN's rule on this transport.
func TestBarrierSecret_RequiresTLS(t *testing.T) {
	serverTLS, clientTLS := sotest.TLSPair(t)
	sotest.RunBarrierSecretTLS(t, "unix", secretTarget(t, nil, nil), secretTarget(t, serverTLS, clientTLS))
}

// secretTarget serves a SecretProbe on a Unix socket, over TLS when serverTLS
// is set, and connects a client to it.
func secretTarget(t *testing.T, serverTLS, clientTLS *tls.Config) sotest.SecretTarget {
	t.Helper()
	socketPath := tempSocketPath(t)
	lis, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	probe := &sotest.SecretProbe{}
	probe.Serve(t, lis, serverTLS)
	opts := []transport.Option{transport.WithAddress(socketPath), transport.WithTimeout(sotest.RequestTimeout)}
	if clientTLS != nil {
		opts = append(opts, transport.WithTLSConfig(clientTLS))
	}
	tr, err := New(opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return sotest.SecretTarget{Client: tr, Reached: probe.Reached}
}
