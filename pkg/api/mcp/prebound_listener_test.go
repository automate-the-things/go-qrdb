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

package mcp

import (
	"errors"
	"net"
	"testing"
)

// TestWithListener_ServesOnTheHandedOverSocket pins go-qrdb#693 for MCP: the
// server serves on the listener it was handed and never binds its configured
// address, so the sealed-window handover can keep the port held.
func TestWithListener_ServesOnTheHandedOverSocket(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	// A configured address that cannot bind proves it is not used.
	srv := NewServer(newMockKVService(), newMockAdminService(), "256.0.0.1:1",
		WithTLS(testTLSConfig(t)), WithListener(ln))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	if got, want := srv.Addr(), ln.Addr().String(); got != want {
		t.Fatalf("Addr() = %q, want the handed-over listener %q", got, want)
	}
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial the served listener: %v", err)
	}
	_ = conn.Close()
}

// TestWithListener_RefusedStartClosesIt pins the ownership contract: a Start
// that refuses to serve still owns the handed listener and closes it, rather
// than leaking a bound port nobody will ever serve or release.
func TestWithListener_RefusedStartClosesIt(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", WithListener(ln))
	err = srv.Start()
	var want *TLSNotConfiguredError
	if !errors.As(err, &want) {
		t.Fatalf("Start = %v, want *TLSNotConfiguredError", err)
	}
	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("listener still open after a refused Start (Accept err = %v)", err)
	}
}
