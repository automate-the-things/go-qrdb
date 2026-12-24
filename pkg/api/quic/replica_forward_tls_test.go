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

package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
)

// TestFrameForwarder_PresentsItsCertificate proves a member receives this
// node's certificate, whichever issuer the member names in its request.
func TestFrameForwarder_PresentsItsCertificate(t *testing.T) {
	ca, other := replicaforwardtest.NewCA(t), replicaforwardtest.NewCA(t)
	anyIssuer := ca.TLS(t, "node-1")
	anyIssuer.ClientAuth, anyIssuer.ClientCAs = tls.RequireAnyClientCert, other.Pool
	for name, cfg := range map[string]*tls.Config{
		"member":                           ca.TLS(t, "node-1"),
		"member that names another issuer": anyIssuer,
	} {
		t.Run(name, func(t *testing.T) {
			cfg.NextProtos = wire.Protocols()
			udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = udp.Close() })
			tr := &quicgo.Transport{Conn: udp}
			t.Cleanup(func() { _ = tr.Close() })
			ln, err := tr.Listen(cfg, &quicgo.Config{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ln.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cc, err := newALPNForwarder(t, ca).dialOnce(ctx, ln.Addr().String())
			if err != nil {
				t.Fatalf("a member was refused: %v", err)
			}
			defer cc.close("test done")
			// Accept returns once the member has verified the certificate.
			conn, err := ln.Accept(ctx)
			if err != nil {
				t.Fatalf("the member refused the connection: %v", err)
			}
			if got := conn.ConnectionState().TLS.PeerCertificates[0].URIs[0].Path; got != "/node/node-a" {
				t.Fatalf("the member was presented %q, want node-a's certificate", got)
			}
		})
	}
}

// TestFrameForwarder_RefusesAnotherCA proves a peer whose certificate another
// CA issued is refused in the handshake.
func TestFrameForwarder_RefusesAnotherCA(t *testing.T) {
	addr, streams := startALPNPeer(t, replicaforwardtest.NewCA(t), wire.Protocols())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cc, err := newALPNForwarder(t, replicaforwardtest.NewCA(t)).dialOnce(ctx, addr)
	if err == nil {
		cc.close("test done")
		t.Fatal("a peer from another CA was accepted")
	}
	var refused *tls.CertificateVerificationError
	if !errors.As(err, &refused) {
		t.Fatalf("error = %v (%T), want *tls.CertificateVerificationError", err, err)
	}
	if n := streams.Load(); n != 0 {
		t.Fatalf("the refused peer accepted %d streams", n)
	}
}

// TestFrameForwarder_EmptyNodeCertificateForwardsNothing proves a node
// certificate that cannot be presented leaves the forwarder without a signing
// key, so it forwards nothing: it never dials without the certificate.
func TestFrameForwarder_EmptyNodeCertificateForwardsNothing(t *testing.T) {
	nodeTLS := replicaforwardtest.NewCA(t).TLS(t, "node-a")
	nodeTLS.Certificates[0].Certificate = nil
	if f := NewFrameForwarder(replicaforward.Config{Timeout: time.Second}, nodeTLS); f.key != nil {
		t.Fatal("the forwarder kept a signing key without a certificate to present")
	}
}
