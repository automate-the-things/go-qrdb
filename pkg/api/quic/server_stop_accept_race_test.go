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
	"sync"
	"testing"
	"time"
)

// TestServer_Stop_ClosesAConnectionAcceptedAfterItsClosePass pins the
// acceptLoop/Stop interleaving in which a connection is stored in s.conns
// only after Stop's close pass has ranged over it. Accept keeps returning
// connections that were queued when the listener closed, so this happens in
// production; the hooks only make it deterministic. Before the fix nothing
// closed that connection, its handleConnection sat in AcceptStream, and Stop
// hung in wg.Wait until the client's idle timeout.
func TestServer_Stop_ClosesAConnectionAcceptedAfterItsClosePass(t *testing.T) {
	accepted := make(chan struct{})
	closePassDone := make(chan struct{})
	var once sync.Once
	hooks := func(s *Server) {
		s.testHookAccepted = func() {
			once.Do(func() {
				close(accepted)
				<-closePassDone
			})
		}
		// Stop runs twice: here and in the test cleanup.
		s.testHookConnsClosed = sync.OnceFunc(func() { close(closePassDone) })
	}
	env := startIntegrationServerWithHandlers(t, &mockKVService{}, &mockAdminService{}, nil, hooks)

	conn := env.dialServer(t)
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("the server never accepted the connection")
	}

	// dialServer's client idles out after 5s; Stop must not wait for that.
	limit := 2 * time.Second
	select {
	case <-stopAsync(env.srv):
	case <-time.After(limit):
		t.Fatalf("Stop did not return within %v: a connection accepted after its close pass was left open", limit)
	}
	select {
	case <-conn.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("the late connection was never closed")
	}
}
