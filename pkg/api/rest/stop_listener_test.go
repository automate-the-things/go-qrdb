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

package rest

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
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0")
	srv.listener = ln

	srv.Stop()
	if !ln.closed.Load() {
		t.Fatal("Stop returned with its listener open: Shutdown never saw it")
	}
	if err := srv.server.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve after Stop = %v, want http.ErrServerClosed", err)
	}
	if n := ln.accepts.Load(); n != 0 {
		t.Fatalf("the late Serve called Accept %d times, want none", n)
	}
}
