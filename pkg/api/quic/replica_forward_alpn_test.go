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
	"errors"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
)

// startALPNPeer starts a real QUIC listener that offers protos and counts
// the streams it accepts, so a test can prove no request frame was read.
func startALPNPeer(t *testing.T, ca *replicaforwardtest.CA, protos []string) (string, *atomic.Int32) {
	t.Helper()
	cfg := ca.TLS(t, "node-1")
	cfg.NextProtos = protos
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	tr := &quicgo.Transport{Conn: udp}
	ln, err := tr.Listen(cfg, &quicgo.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); _ = ln.Close(); _ = tr.Close(); _ = udp.Close() })
	var streams atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			go func() {
				for {
					if _, err := conn.AcceptStream(ctx); err != nil {
						return
					}
					streams.Add(1)
				}
			}()
		}
	}()
	return ln.Addr().String(), &streams
}

func newALPNForwarder(t *testing.T, ca *replicaforwardtest.CA) *FrameForwarder {
	t.Helper()
	f := NewFrameForwarder(replicaforward.Config{RootCAs: ca.Pool, Timeout: 3 * time.Second}, ca.TLS(t, "node-a"))
	t.Cleanup(f.Close)
	return f
}

// TestReplicaForward_DisjointALPN_Alert120 proves SPEC row rolling-upgrades
// clauses (2) and (3) on the QUIC forwarding channel: a peer that offers no
// identifier of wire.Protocols ends the real handshake with the
// no_application_protocol alert, which the forwarder surfaces as the typed
// *clusterkeys.WireVersionError naming the identifiers it offered and its
// release, at once (no retry until the connect timeout) and before any
// request frame reaches the peer.
func TestReplicaForward_DisjointALPN_Alert120(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	addr, streams := startALPNPeer(t, ca, []string{"qrdb-quic/99-unknown"})
	f := newALPNForwarder(t, ca)

	start := time.Now()
	s, err := f.stream(context.Background(), addr)
	if s != nil {
		t.Fatal("stream opened to a peer sharing no wire version")
	}
	var refused *clusterkeys.WireVersionError
	if !errors.As(err, &refused) {
		t.Fatalf("stream error = %v (%T), want *clusterkeys.WireVersionError", err, err)
	}
	if refused.Channel != "quic" || refused.Local != release.Version() || !slices.Equal(refused.Offered, wire.Protocols()) {
		t.Fatalf("refusal = %+v, want channel quic, local %q, offered %q", refused, release.Version(), wire.Protocols())
	}
	if elapsed := time.Since(start); elapsed >= 3*time.Second {
		t.Fatalf("refusal took %v, want it before the connect timeout (no retry)", elapsed)
	}
	if n := streams.Load(); n != 0 {
		t.Fatalf("peer accepted %d streams, want none", n)
	}

	// The refusal reaches the forwarding send as the error, not as an
	// unreachable target to try the next replica on.
	if _, err := f.dial(context.Background(), addr); !errors.As(err, &refused) {
		t.Fatalf("dial error = %v, want *clusterkeys.WireVersionError", err)
	}
}

// TestReplicaForward_SharedALPN_Forwards proves the other half: a peer that
// prefers an identifier this build lacks but keeps this build's identifier
// (an N+1 peer seen from N) negotiates the shared one and opens a stream.
func TestReplicaForward_SharedALPN_Forwards(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	peer := append([]string{"qrdb-quic/99-next"}, wire.Protocols()...)
	addr, _ := startALPNPeer(t, ca, peer)
	f := newALPNForwarder(t, ca)

	cc, err := f.dial(context.Background(), addr)
	if err != nil {
		t.Fatalf("dial to a peer sharing %q: %v", wire.Protocols()[0], err)
	}
	defer cc.close("test done")
	if got := cc.conn.ConnectionState().TLS.NegotiatedProtocol; !wire.Accepts(got) || got != wire.Protocols()[0] {
		t.Fatalf("negotiated %q, want %q", got, wire.Protocols()[0])
	}
}

// TestProtocols_CurrentFirstAndCopied pins the list contract: non-empty,
// current identifier first, every entry accepted, and a caller cannot change
// the build's list through the returned slice.
func TestProtocols_CurrentFirstAndCopied(t *testing.T) {
	got := wire.Protocols()
	if len(got) == 0 || len(got) > 2 {
		t.Fatalf("Protocols() = %q, want the current identifier and at most one previous", got)
	}
	for _, p := range got {
		if !wire.Accepts(p) {
			t.Fatalf("Accepts(%q) = false for an entry of Protocols()", p)
		}
	}
	got[0] = "mutated"
	if wire.Protocols()[0] == "mutated" || wire.Accepts("mutated") || wire.Accepts("") {
		t.Fatal("Protocols() shares its backing array with the build's list")
	}
}
