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

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// event is a put of key at rev, as a watcher delivers it.
func event(key string, rev int64) *Event {
	return &Event{Type: EventPut, Kv: &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev}}
}

// queued drains what w has queued, without waiting.
func queued(w *watcher) []WatchResponse {
	var got []WatchResponse
	for {
		select {
		case resp := <-w.events:
			got = append(got, resp)
		default:
			return got
		}
	}
}

// TestWatcher_NothingQueuedAfterADrop proves a watcher that dropped a
// response queues nothing after it -- no later fragment of the revision that
// lost a part, and no later revision -- even once its reader has made room.
func TestWatcher_NothingQueuedAfterADrop(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{FragmentBytes: 1}, 1, context.Background())
	w.deliver(WatchResponse{Revision: 4, Events: []*Event{event("k", 4)}})
	// The buffer is full: revision 5's first part is dropped.
	w.deliver(WatchResponse{Revision: 5, Events: []*Event{event("k", 5), event("k", 5)}})
	if !errors.Is(w.Err(), ErrWatcherOverflow) {
		t.Fatalf("Err = %v, want %v", w.Err(), ErrWatcherOverflow)
	}
	if got := queued(w); len(got) != 1 || got[0].Revision != 4 {
		t.Fatalf("queued = %+v, want revision 4 only", got)
	}
	for rev := int64(6); rev < 40; rev++ {
		w.deliver(WatchResponse{Revision: rev, Events: []*Event{event("k", rev), event("k", rev)}})
		if got := queued(w); len(got) != 0 {
			t.Fatalf("after the drop, queued %+v", got)
		}
	}
}

// TestWatcher_DropEndsAFragmentedRevision proves a revision whose part was
// dropped is never reported complete: no part after the drop is queued, so
// the reader sees no final (Fragment == false) part of it.
func TestWatcher_DropEndsAFragmentedRevision(t *testing.T) {
	for i := 0; i < 200; i++ {
		w := newWatcher(1, []byte("k"), nil, WatchOptions{FragmentBytes: 1}, 1, context.Background())
		done := make(chan []WatchResponse)
		go func() {
			var got []WatchResponse
			for {
				select {
				case resp := <-w.events:
					got = append(got, resp)
				case <-w.ctx.Done():
					done <- append(got, queued(w)...)
					return
				}
			}
		}()
		evs := make([]*Event, 64)
		for j := range evs {
			evs[j] = event("k", 5)
		}
		w.deliver(WatchResponse{Revision: 5, Events: evs})
		w.cancel()
		got := <-done
		if w.Err() == nil {
			continue
		}
		if n := len(got); n > 0 && !got[n-1].Fragment {
			t.Fatalf("run %d: %d of 64 parts queued, the last marked complete after a drop", i, n)
		}
	}
}

// TestWatcher_FailedReplayDeliversNothingStaged proves a replay that fails
// discards the live events staged behind it, as well as progress, and ends
// the watch.
func TestWatcher_FailedReplayDeliversNothingStaged(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{StartRevision: 1}, 8, context.Background())
	w.beginReplay()
	w.send(WatchResponse{Revision: 10, Events: []*Event{event("k", 10)}})
	w.send(WatchResponse{Revision: 10})
	w.finishReplay(true)
	if got := queued(w); len(got) != 0 {
		t.Fatalf("failed replay queued %+v", got)
	}
	if w.ctx.Err() == nil {
		t.Fatal("failed replay left the watch running")
	}
	w.send(WatchResponse{Revision: 11, Events: []*Event{event("k", 11)}})
	if got := queued(w); len(got) != 0 {
		t.Fatalf("after a failed replay, queued %+v", got)
	}
}

// TestHub_Publish_NativeWatchGetsOneResponsePerEvent proves only a revision
// stream gets a revision's events grouped: a watch of any other transport
// keeps one response per event, so a large revision does not become one
// line its reader cannot take.
func TestHub_Publish_NativeWatchGetsOneResponsePerEvent(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	h.Publish(7, []Change{put("p/a", 7), put("p/b", 7), put("p/c", 7)})
	for i, resp := range collectN(t, w, 3) {
		if len(resp.Events) != 1 || resp.Revision != 7 {
			t.Fatalf("response %d = %+v, want one event of revision 7", i, resp)
		}
	}
}

// TestHub_Publish_NoWatchesNotifies proves a publication with no watch
// registered still advances the notified revision, and that every watch's
// registration and removal is counted.
func TestHub_Publish_NoWatchesNotifies(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.Publish(3, []Change{put("p/a", 3)})
	if n := h.notified.Load(); n != 3 {
		t.Fatalf("notified = %d, want 3", n)
	}
	w, err := h.Watch(context.Background(), "p/a")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if n := h.watchCount.Load(); n != 1 {
		t.Fatalf("watchCount = %d, want 1", n)
	}
	h.Publish(4, []Change{put("p/a", 4)})
	if got := collectN(t, w, 1)[0]; got.Revision != 4 {
		t.Fatalf("got %+v, want revision 4", got)
	}
	_ = w.Close()
	if n := h.watchCount.Load(); n != 0 {
		t.Fatalf("watchCount = %d after Close, want 0", n)
	}
	h.Publish(5, nil)
	if n := h.notified.Load(); n != 5 {
		t.Fatalf("notified = %d, want 5", n)
	}
}

// bareWatcher is a Watcher that cannot say what revision it registered at.
type bareWatcher struct{ events chan WatchResponse }

func (w bareWatcher) Events() <-chan WatchResponse { return w.events }
func (bareWatcher) WatchID() int64                 { return 1 }
func (bareWatcher) Close() error                   { return nil }
func (bareWatcher) Err() error                     { return nil }

// TestGuarded_CreatedRevisionUnknown proves Guarded reports an inner
// watcher's unknown registration revision as unknown, not as revision 0.
func TestGuarded_CreatedRevisionUnknown(t *testing.T) {
	g := NewGuarded(bareWatcher{events: make(chan WatchResponse)}, nil, func() error { return nil })
	defer g.Close()
	if rev, ok := CreatedRevision(g); ok {
		t.Fatalf("CreatedRevision = %d, true; want unknown", rev)
	}
	h := NewHub()
	defer h.Close()
	h.MarkNotified(9)
	w, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	g2 := NewGuarded(w, nil, func() error { return nil })
	defer g2.Close()
	if rev, ok := CreatedRevision(g2); !ok || rev != 9 {
		t.Fatalf("CreatedRevision = %d, %v; want 9, true", rev, ok)
	}
}
