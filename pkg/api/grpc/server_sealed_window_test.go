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

package grpc

import "testing"

// TestWithSealedWindowProbe_StoresProbe verifies the option threads
// through NewServer and lands on the Server struct so Start() will
// install the interceptor when the gRPC server boots.
func TestWithSealedWindowProbe_StoresProbe(t *testing.T) {
	probe := newProbe(true)
	srv := NewServer(nil, nil, "127.0.0.1:0", WithSealedWindowProbe(probe))
	if srv.sealedWindowProbe == nil {
		t.Fatalf("WithSealedWindowProbe did not set sealedWindowProbe on Server")
	}
	if got := srv.sealedWindowProbe.IsSealed(); !got {
		t.Errorf("probe IsSealed() = %v, want true", got)
	}
}

// TestNoSealedWindowProbe_NotStored verifies that omitting the option
// leaves sealedWindowProbe nil, in which case Start() must not install
// the interceptor.
func TestNoSealedWindowProbe_NotStored(t *testing.T) {
	srv := NewServer(nil, nil, "127.0.0.1:0")
	if srv.sealedWindowProbe != nil {
		t.Fatalf("sealedWindowProbe = %v, want nil", srv.sealedWindowProbe)
	}
}
