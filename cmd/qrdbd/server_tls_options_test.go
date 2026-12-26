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

package main

import "testing"

// TestServerTLSOptions_WiredPoolAddsTheVerifier: a bundle whose client trust
// pool is wired hands every server it serves the pool as its peer-chain
// verifier, beside the TLS configuration and the CA pool.
func TestServerTLSOptions_WiredPoolAddsTheVerifier(t *testing.T) {
	bundle := testBundle(t)
	if bundle.trustPool == nil {
		t.Fatal("testBundle did not wire the client trust pool")
	}
	if got := len(bundle.serverTLSOptions()); got != 3 {
		t.Fatalf("%d server options, want TLS, CA pool and the peer-chain verifier", got)
	}
}

// TestServerTLSOptions_UnwiredPoolAddsNoVerifier: a bundle with no client
// trust pool hands no peer-chain verifier, rather than a nil pool wrapped as
// a non-nil verifier that every transport would then call.
func TestServerTLSOptions_UnwiredPoolAddsNoVerifier(t *testing.T) {
	bundle, err := generateCATLS()
	if err != nil {
		t.Fatalf("generateCATLS: %v", err)
	}
	if bundle.trustPool != nil {
		t.Fatal("generateCATLS wired a client trust pool")
	}
	if got := len(bundle.serverTLSOptions()); got != 2 {
		t.Fatalf("%d server options, want TLS and CA pool alone", got)
	}
}
