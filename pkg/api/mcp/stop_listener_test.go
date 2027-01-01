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

package mcp

import (
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
)

// recordingListener records whether it was closed and how often it was asked
// to accept.
type recordingListener struct {
	net.Listener
	closed  atomic.Bool
	accepts atomic.Int32
}

func newRecordingListener(t *testing.T) *recordingListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return &recordingListener{Listener: ln}
}

func (l *recordingListener) Accept() (net.Conn, error) {
	l.accepts.Add(1)
	return l.Listener.Accept()
}

func (l *recordingListener) Close() error {
	err := l.Listener.Close()
	l.closed.Store(true)
	return err
}

// TestStop_ClosesListenerServeHasNotRegistered holds Serve back until Stop
// has run, the order a Stop straight after Start can produce: the server is
// as Start leaves it before its Serve goroutine is scheduled. The listener is
// closed when Stop returns, and the late Serve accepts nothing (#2830).
func TestStop_ClosesListenerServeHasNotRegistered(t *testing.T) {
	ln := newRecordingListener(t)
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0")
	srv.httpSrv = newHTTPServer(http.NotFoundHandler())
	srv.listener = ln

	srv.Stop()
	if !ln.closed.Load() {
		t.Fatal("Stop returned with its listener open: Shutdown never saw it")
	}
	if err := srv.httpSrv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve after Stop = %v, want http.ErrServerClosed", err)
	}
	if n := ln.accepts.Load(); n != 0 {
		t.Fatalf("the late Serve called Accept %d times, want none", n)
	}
}

// TestStop_StraightAfterStartClosesListener stops a server straight after
// Start, whichever of Stop and the Serve goroutine comes first: the listener
// is closed when Stop returns (#2830).
func TestStop_StraightAfterStartClosesListener(t *testing.T) {
	tlsCfg := testTLSConfig(t)
	for i := 0; i < 200; i++ {
		ln := newRecordingListener(t)
		srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
			WithTLS(tlsCfg), WithListener(ln))
		if err := srv.Start(); err != nil {
			t.Fatalf("iteration %d: Start: %v", i, err)
		}
		srv.Stop()
		if !ln.closed.Load() {
			t.Fatalf("iteration %d: Stop returned with its listener open", i)
		}
	}
}
