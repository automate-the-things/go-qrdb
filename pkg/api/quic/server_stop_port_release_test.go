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
	"net"
	"testing"
)

// TestServer_Stop_ReleasesThePortBeforeReturning pins that a server can be
// started again on the same address the moment Stop returns, even when Stop
// had to close a live client connection. A system-scope enable-encryption
// migration does exactly that: it stops this server and starts its
// replacement on the same port. quic-go keeps a closed connection's IDs
// registered for about three probe timeouts so it can repeat
// CONNECTION_CLOSE to a peer that retransmits, and a listener created with
// quic.ListenAddr keeps its UDP socket open until they expire -- so the
// replacement's bind failed with "address already in use" and the migration
// left the node without a QUIC listener.
func TestServer_Stop_ReleasesThePortBeforeReturning(t *testing.T) {
	env := startAckTestServer(t)

	// A live connection that Stop has to close.
	conn := env.dialServer(t)
	_ = requestWithoutClosing(t, conn, ackTestMethod).Close()

	addr := env.srv.Addr()
	env.srv.Stop()

	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve %s: %v", addr, err)
	}
	rebound, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		t.Fatalf("bind %s right after Stop: %v", addr, err)
	}
	_ = rebound.Close()
}
