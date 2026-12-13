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
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// nextNonCreated returns w's next response that is not a Created response.
func nextNonCreated(t *testing.T, w Watcher) WatchResponse {
	t.Helper()
	for {
		select {
		case resp := <-w.Events():
			if resp.Created {
				continue
			}
			return resp
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a response")
		}
	}
}

// TestHub_RequestProgress_BehindDeliveredEvents proves a progress response
// queues behind the events already handed to the watcher and carries the
// hub's notified revision, never one ahead of what the watcher was sent.
func TestHub_RequestProgress_BehindDeliveredEvents(t *testing.T) {
	h := NewHub()
	w, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	h.NotifyPut([]byte("k"), &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 5}, nil)
	h.MarkNotified(5)
	if !RequestProgress(w) {
		t.Fatal("hub watcher is not a ProgressRequester")
	}

	first := nextNonCreated(t, w)
	if len(first.Events) != 1 || first.Progress {
		t.Fatalf("first response = %+v, want the put event", first)
	}
	prog := nextNonCreated(t, w)
	if !prog.Progress || len(prog.Events) != 0 || prog.Revision != 5 {
		t.Fatalf("progress response = %+v, want Progress at revision 5", prog)
	}
}

// TestHub_MarkNotified_Monotonic proves the notified watermark never moves
// backwards.
func TestHub_MarkNotified_Monotonic(t *testing.T) {
	h := NewHub()
	h.MarkNotified(9)
	h.MarkNotified(4)
	if got := h.NotifiedRevision(); got != 9 {
		t.Fatalf("NotifiedRevision = %d, want 9", got)
	}
}

// TestGuarded_ForwardsRequestProgress proves the Guarded wrapper passes a
// progress request through to the hub watcher it wraps.
func TestGuarded_ForwardsRequestProgress(t *testing.T) {
	h := NewHub()
	inner, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	g := NewGuarded(inner, make(chan struct{}), func() error { return nil })
	defer g.Close()
	h.MarkNotified(3)
	if !RequestProgress(g) {
		t.Fatal("Guarded is not a ProgressRequester")
	}
	prog := nextNonCreated(t, g)
	if !prog.Progress || prog.Revision != 3 {
		t.Fatalf("progress response = %+v, want Progress at revision 3", prog)
	}
}
