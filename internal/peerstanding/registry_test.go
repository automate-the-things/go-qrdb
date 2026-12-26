// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package peerstanding

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errLost = errors.New("standing lost")

// openConn returns both ends of a loopback TCP connection.
func openConn(t *testing.T) (server, client net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	}()
	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server, err = ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() {
		for _, c := range []net.Conn{server, client} {
			if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("close: %v", err)
			}
		}
	})
	return server, client
}

func requireClosed(t *testing.T, client net.Conn) {
	t.Helper()
	if err := client.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("read = %v, want EOF: the connection is still open", err)
	}
}

func requireOpen(t *testing.T, server, client net.Conn) {
	t.Helper()
	if _, err := server.Write([]byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if _, err := io.ReadFull(client, make([]byte, 1)); err != nil {
		t.Fatalf("read: %v", err)
	}
}

func requireNoConns(t *testing.T, r *Registry) {
	t.Helper()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.conns) != 0 {
		t.Fatalf("the registry still keeps %d peers", len(r.conns))
	}
}

func TestRegistry_CloseClosesThatPeerOnly(t *testing.T) {
	r := NewRegistry()
	var causes []error
	track := func(thumbprint string, conn net.Conn) func() {
		return r.Track(thumbprint, func(cause error) error {
			causes = append(causes, cause)
			return conn.Close()
		})
	}
	a1Server, a1Client := openConn(t)
	a2Server, a2Client := openConn(t)
	bServer, bClient := openConn(t)
	track("a", a1Server)
	track("a", a2Server)
	untrackB := track("b", bServer)

	if err := r.Close("a", errLost); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireClosed(t, a1Client)
	requireClosed(t, a2Client)
	requireOpen(t, bServer, bClient)
	if len(causes) != 2 || !errors.Is(causes[0], errLost) || !errors.Is(causes[1], errLost) {
		t.Fatalf("causes = %v, want the given cause twice", causes)
	}

	// Closed connections are forgotten, and an unknown peer has none.
	for _, thumbprint := range []string{"a", "unknown"} {
		if err := r.Close(thumbprint, errLost); err != nil {
			t.Fatalf("Close(%s): %v", thumbprint, err)
		}
	}
	if len(causes) != 2 {
		t.Fatalf("closers ran %d times, want 2", len(causes))
	}
	untrackB()
	requireNoConns(t, r)
}

// One connection that fails to close does not keep the peer's others open.
func TestRegistry_CloseReportsEveryError(t *testing.T) {
	r := NewRegistry()
	err1, err2 := errors.New("one"), errors.New("two")
	server, client := openConn(t)
	r.Track("a", func(error) error { return err1 })
	r.Track("a", func(error) error { return server.Close() })
	r.Track("a", func(error) error { return err2 })

	err := r.Close("a", errLost)
	if !errors.Is(err, err1) || !errors.Is(err, err2) {
		t.Fatalf("Close = %v, want both errors", err)
	}
	requireClosed(t, client)
	requireNoConns(t, r)
}

func TestRegistry_UntrackOnClose(t *testing.T) {
	r := NewRegistry()
	server, client := openConn(t)
	untrack := r.Track("a", func(error) error { return server.Close() })
	other, otherClient := openConn(t)
	untrackOther := r.Track("a", func(error) error { return other.Close() })

	untrack()
	untrack()
	if err := r.Close("a", errLost); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireOpen(t, server, client)
	requireClosed(t, otherClient)
	untrackOther()
	requireNoConns(t, r)

	// A transport that untracks from inside its close does not deadlock.
	var inner func()
	inner = r.Track("a", func(error) error {
		inner()
		return nil
	})
	if err := r.Close("a", errLost); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireNoConns(t, r)
}

func TestRegistry_ConcurrentTrackAndClose(t *testing.T) {
	const workers, rounds = 8, 200
	r := NewRegistry()
	var wg sync.WaitGroup
	for w := range workers {
		thumbprint := []string{"a", "b"}[w%2]
		wg.Go(func() {
			for range rounds {
				var closed atomic.Int32
				untrack := r.Track(thumbprint, func(error) error {
					closed.Add(1)
					return nil
				})
				// Tracked before this call, so closed when it returns,
				// whichever caller's Close ran the closer.
				if err := r.Close(thumbprint, errLost); err != nil {
					t.Errorf("Close: %v", err)
				}
				if n := closed.Load(); n != 1 {
					t.Errorf("closer ran %d times by the time Close returned, want 1", n)
				}
				untrack()
			}
		})
		wg.Go(func() {
			for range rounds {
				r.Track(thumbprint, func(error) error { return nil })()
				r.SetStanding(thumbprint, &Refusal{Reason: ReasonStateRejected})
				r.WithoutStanding(thumbprint)
			}
		})
	}
	wg.Wait()
	requireNoConns(t, r)
}

func TestRegistry_StandingIsTheLastJudgment(t *testing.T) {
	r := NewRegistry()
	if _, ok := r.WithoutStanding("a"); ok {
		t.Fatal("a peer never judged is held as without standing")
	}
	older := r.Track("a", func(error) error { return nil })
	refusal := &Refusal{Reason: ReasonEvidenceStale, Detail: "old"}
	r.SetStanding("a", refusal)
	refusal.Detail = "changed by the caller"

	// The older connection ends before the judged one is tracked.
	older()
	got, ok := r.WithoutStanding("a")
	if !ok || got != (Refusal{Reason: ReasonEvidenceStale, Detail: "old"}) {
		t.Fatalf("WithoutStanding = %+v, %v, want the recorded refusal", got, ok)
	}
	if _, ok := r.WithoutStanding("b"); ok {
		t.Fatal("another peer is held as without standing")
	}
	r.SetStanding("a", nil)
	if _, ok := r.WithoutStanding("a"); ok {
		t.Fatal("a peer whose last judgment passed is held as without standing")
	}
}
