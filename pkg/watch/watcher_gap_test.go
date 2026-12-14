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
)

// TestWatcher_CancelledWatcherQueuesNothing: once a watcher is cancelled (an
// overflow dropped a fragment), no later response is queued even when its
// buffer has room again. A select whose send and Done cases are both ready
// picks one at random, so before the fix about half the attempts queued.
func TestWatcher_CancelledWatcherQueuesNothing(t *testing.T) {
	for i := 0; i < 200; i++ {
		w := newWatcher(1, []byte("k"), nil, WatchOptions{}, 4, context.Background())
		w.cancel()
		if w.enqueue(WatchResponse{Revision: 5}) {
			t.Fatalf("attempt %d: a cancelled watcher queued a response", i)
		}
		if n := len(w.events); n != 0 {
			t.Fatalf("attempt %d: %d responses queued after cancellation", i, n)
		}
	}
}

// TestWatcher_OverflowEndsAFragmentSequence: a fragment dropped by an
// overflow ends the revision's delivery -- its final (Fragment=false) part
// never follows -- and the watcher ends with ErrWatcherOverflow.
func TestWatcher_OverflowEndsAFragmentSequence(t *testing.T) {
	w := newWatcher(1, []byte("p/"), []byte("p0"), WatchOptions{FragmentBytes: 1}, 1, context.Background())
	resp := WatchResponse{Revision: 3, Events: []*Event{put("p/a", 3).event(), put("p/b", 3).event(), put("p/c", 3).event()}}
	w.deliver(resp)
	if n := len(w.events); n != 1 {
		t.Fatalf("%d responses queued, want only the first fragment", n)
	}
	if got := <-w.events; !got.Fragment {
		t.Fatalf("queued %+v, want the first fragment", got)
	}
	// The consumer freed its slot; the rest of the revision stays undelivered.
	w.deliver(WatchResponse{Revision: 4, Events: []*Event{put("p/d", 4).event()}})
	if n := len(w.events); n != 0 {
		t.Fatalf("%d responses queued after the overflow", n)
	}
	if w.Err() != ErrWatcherOverflow {
		t.Fatalf("Err = %v, want ErrWatcherOverflow", w.Err())
	}
}

// TestWatcher_FailedReplayDiscardsStagedEvents: a replay that failed hands
// over nothing it staged -- not a live revision above the history gap, nor a
// progress response -- and cancels the watch.
func TestWatcher_FailedReplayDiscardsStagedEvents(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{StartRevision: 2}, 8, context.Background())
	w.beginReplay()
	w.send(WatchResponse{Revision: 9, Events: []*Event{put("k", 9).event()}})
	w.send(WatchResponse{Revision: 9, Progress: true})
	w.finishReplay(true)
	if n := len(w.events); n != 0 {
		t.Fatalf("%d staged responses delivered by a failed replay, want none", n)
	}
	if w.ctx.Err() == nil {
		t.Fatal("a failed replay left the watch running")
	}
	if w.unsynced.Load() {
		t.Fatal("the watcher still reads as unsynced")
	}
}

// TestHub_Publish_PlainWatchKeepsOneResponsePerEvent: a watch without the
// etcd semantics receives a multi-key revision as one response per event, as
// every transport but etcd always has (docs/etcd-watch/README.md).
func TestHub_Publish_PlainWatchKeepsOneResponsePerEvent(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	h.Publish(7, []Change{put("p/a", 7), put("p/b", 7)})
	got := collectN(t, w, 2)
	if len(got[0].Events) != 1 || len(got[1].Events) != 1 {
		t.Fatalf("responses = %+v, want one event per response", got)
	}
	if h.notified.Load() != 7 {
		t.Fatalf("notified = %d, want 7", h.notified.Load())
	}
}

// TestHub_Publish_EmptyHubAdvancesNotified: with no watch registered,
// Publish still advances the notified revision, and a watch registered after
// it is created at that revision.
func TestHub_Publish_EmptyHubAdvancesNotified(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.Publish(4, []Change{put("p/a", 4)})
	if n := h.notified.Load(); n != 4 {
		t.Fatalf("notified = %d, want 4", n)
	}
	w, err := h.Watch(context.Background(), "p/a")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()
	if rev, ok := CreatedRevision(w); !ok || rev != 4 {
		t.Fatalf("CreatedRevision = %d, %v; want 4, true", rev, ok)
	}
	h.Publish(5, []Change{put("p/a", 5)})
	if got := collectN(t, w, 1)[0]; got.Revision != 5 {
		t.Fatalf("response = %+v, want revision 5", got)
	}
}

// event is c as a watch event.
func (c Change) event() *Event { return &Event{Type: c.Type, Kv: c.KV} }
