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

package watch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// guardedOverHub opens a real hub watcher on key and guards it with ended.
func guardedOverHub(t *testing.T, ended <-chan struct{}, cause func() error) (*Hub, Watcher, *Guarded) {
	t.Helper()
	hub := NewHub()
	t.Cleanup(hub.Close)
	inner, err := hub.Watch(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	return hub, inner, NewGuarded(inner, ended, cause)
}

func putK(hub *Hub, rev int64) {
	hub.NotifyPut([]byte("k"), &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), CreateRevision: rev, ModRevision: rev}, nil)
}

// drainClosed reads ch until it closes, failing after 10s.
func drainClosed(t *testing.T, ch <-chan WatchResponse) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("events channel still open after 10s")
		}
	}
}

// TestGuarded_ForwardsUntilEnded: events pass through until ended closes;
// then the stream closes, Err reports the cause, and the inner watcher is
// closed with it.
func TestGuarded_ForwardsUntilEnded(t *testing.T) {
	ended := make(chan struct{})
	cause := errors.New("sealed")
	hub, inner, g := guardedOverHub(t, ended, func() error { return cause })
	putK(hub, 1)
	select {
	case resp := <-g.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("forwarded %d events, want 1", len(resp.Events))
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no event forwarded")
	}
	if err := g.Err(); err != nil {
		t.Fatalf("Err before the end = %v, want nil", err)
	}
	close(ended)
	drainClosed(t, g.Events())
	if err := g.Err(); !errors.Is(err, cause) {
		t.Fatalf("Err after the end = %v, want the cause", err)
	}
	drainClosed(t, inner.Events())
	if g.WatchID() != inner.WatchID() {
		t.Fatalf("WatchID = %d, want the inner watcher's %d", g.WatchID(), inner.WatchID())
	}
}

// readyWatcher is an inner watcher whose event is already queued, so an event
// and the end can both be ready when the Guarded selects.
type readyWatcher struct{ events chan WatchResponse }

func (r *readyWatcher) Events() <-chan WatchResponse { return r.events }
func (r *readyWatcher) WatchID() int64               { return 1 }
func (r *readyWatcher) Close() error                 { return nil }
func (r *readyWatcher) Err() error                   { return nil }

// An event the inner watcher queues after the end must never be forwarded:
// a stream ended by a seal or a quarantine delivers nothing written after it.
// Both are ready at once on every iteration, so a select that does not give
// the end priority forwards the event about half of the time.
func TestGuarded_EndedWinsOverAQueuedEvent(t *testing.T) {
	cause := errors.New("quarantined")
	for i := 0; i < 500; i++ {
		ended := make(chan struct{})
		close(ended)
		inner := &readyWatcher{events: make(chan WatchResponse, 1)}
		inner.events <- WatchResponse{Events: []*Event{{}}}
		g := NewGuarded(inner, ended, func() error { return cause })
		for resp := range g.Events() {
			t.Fatalf("iteration %d: forwarded %d events after the end", i, len(resp.Events))
		}
		if err := g.Err(); !errors.Is(err, cause) {
			t.Fatalf("iteration %d: Err = %v, want the cause", i, err)
		}
	}
}

// TestGuarded_CloseEndsWithoutTheCause: closing the guarded watcher ends the
// stream and the inner watcher, and Err never reports a cause that did not
// happen.
func TestGuarded_CloseEndsWithoutTheCause(t *testing.T) {
	_, inner, g := guardedOverHub(t, make(chan struct{}), func() error {
		t.Error("cause consulted although the watch was not ended by it")
		return nil
	})
	if err := g.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := g.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	drainClosed(t, g.Events())
	drainClosed(t, inner.Events())
	if err := g.Err(); err != nil {
		t.Fatalf("Err after Close = %v, want nil", err)
	}
}

// TestGuarded_InnerEndPassesThrough: when the inner watcher ends on its own,
// the guarded stream closes and reports the inner watcher's error.
func TestGuarded_InnerEndPassesThrough(t *testing.T) {
	_, inner, g := guardedOverHub(t, make(chan struct{}), func() error { return errors.New("unused") })
	_ = inner.Close()
	drainClosed(t, g.Events())
	if got, want := g.Err(), inner.Err(); !errors.Is(got, want) && got != want {
		t.Fatalf("Err = %v, want the inner watcher's %v", got, want)
	}
}


// TestGuarded_CreatedRevisionUnknownPassesThrough: a guard over a watcher
// that cannot report its created revision says so, rather than reporting a
// known revision 0; over a hub watcher it reports the hub's revision.
func TestGuarded_CreatedRevisionUnknownPassesThrough(t *testing.T) {
	ended := make(chan struct{})
	g := NewGuarded(&readyWatcher{events: make(chan WatchResponse)}, ended, func() error { return nil })
	t.Cleanup(func() { _ = g.Close() })
	if rev, ok := g.CreatedRevision(); ok {
		t.Fatalf("CreatedRevision over an unreporting watcher = (%d, true), want unknown", rev)
	}

	_, _, overHub := guardedOverHub(t, make(chan struct{}), func() error { return nil })
	t.Cleanup(func() { _ = overHub.Close() })
	if _, ok := overHub.CreatedRevision(); !ok {
		t.Fatal("CreatedRevision over a hub watcher is unknown, want known")
	}
}
