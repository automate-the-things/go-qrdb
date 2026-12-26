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

package peertls

import (
	"crypto/tls"
	"testing"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

func TestState_TLSPeer(t *testing.T) {
	p := &peer.Peer{AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{Version: tls.VersionTLS13, ServerName: "db.example.com"}}}

	cs := State(p)
	if cs == nil {
		t.Fatal("State = nil for a TLS peer")
	}
	if cs.Version != tls.VersionTLS13 || cs.ServerName != "db.example.com" {
		t.Fatalf("State = %+v; want the peer's connection state", cs)
	}
}

// plaintextInfo is the AuthInfo of a connection that is not TLS.
type plaintextInfo struct{}

func (plaintextInfo) AuthType() string { return "insecure" }

func TestState_NotTLS(t *testing.T) {
	if cs := State(&peer.Peer{AuthInfo: plaintextInfo{}}); cs != nil {
		t.Fatalf("State = %+v for a plaintext peer; want nil", cs)
	}
	if cs := State(&peer.Peer{}); cs != nil {
		t.Fatalf("State = %+v for a peer with no auth info; want nil", cs)
	}
}

func TestState_NilPeer(t *testing.T) {
	if cs := State(nil); cs != nil {
		t.Fatalf("State(nil) = %+v; want nil", cs)
	}
}
