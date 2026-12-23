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

package rest

import (
	"net"
	"runtime"
	"testing"
	"time"
)

// stopPromptly fails the test when Stop takes as long as its wait for a
// Serve that never returns.
func stopPromptly(t *testing.T, what string, srv *Server) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.Stop()
	}()
	select {
	case <-done:
	case <-time.After(serveExitTimeout - time.Second):
		t.Fatalf("%s: Stop hangs", what)
	}
}

// TestServer_StopRightAfterStartReleasesAddress: a Stop that runs before the
// accept loop has begun still returns only once the listener is closed, so
// the same address binds again at once (#2955). On one processor the
// goroutine Start spawned does not reach Serve before Stop unless Stop waits
// for it.
func TestServer_StopRightAfterStartReleasesAddress(t *testing.T) {
	tlsCfg, _ := generateTestTLSConfig(t)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for round := range 50 {
		srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithTLS(tlsCfg), WithHTTP3(false))
		if err := srv.Start(); err != nil {
			t.Fatalf("round %d: Start: %v", round, err)
		}
		addr := srv.Addr()
		srv.Stop()
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("round %d: bind %s right after Stop: %v", round, addr, err)
		}
		_ = ln.Close()
	}
}

// TestServer_StopDoesNotHang: Stop returns promptly on a server that was
// never started, on one whose Start failed, and when called a second time.
func TestServer_StopDoesNotHang(t *testing.T) {
	tlsCfg, _ := generateTestTLSConfig(t)
	stopPromptly(t, "never started", NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithTLS(tlsCfg), WithHTTP3(false)))

	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = taken.Close() }()
	failed := NewServer(&mockKVService{}, &mockAdminService{}, taken.Addr().String(), WithTLS(tlsCfg), WithHTTP3(false))
	if err := failed.Start(); err == nil {
		failed.Stop()
		t.Fatal("Start on a taken address succeeded")
	}
	stopPromptly(t, "failed Start", failed)

	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithTLS(tlsCfg), WithHTTP3(false))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	stopPromptly(t, "first Stop", srv)
	stopPromptly(t, "second Stop", srv)
}

// TestServeExited: the wait ends at once when Serve has returned or never
// ran, and gives up at its bound when Serve does not return.
func TestServeExited(t *testing.T) {
	closed := make(chan struct{})
	close(closed)
	for _, tc := range []struct {
		name    string
		served  chan struct{}
		timeout time.Duration
		want    bool
	}{
		{"never served", nil, time.Minute, true},
		{"returned", closed, time.Minute, true},
		{"still serving", make(chan struct{}), time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := serveExited(tc.served, tc.timeout); got != tc.want {
				t.Fatalf("serveExited = %v, want %v", got, tc.want)
			}
		})
	}
}
