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

	"github.com/jeremyhahn/go-qrdb/internal/watchrev"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// threeEvents is one revision's response of three single-key events.
func threeEvents(rev int64) WatchResponse {
	resp := WatchResponse{Revision: rev}
	for _, k := range []string{"p/a", "p/b", "p/c"} {
		resp.Events = append(resp.Events, &Event{Type: EventPut, Kv: &kv.KeyValue{Key: []byte(k), ModRevision: rev}})
	}
	return resp
}

// After an overflow cancels a watcher, nothing more is queued even once the
// consumer frees a slot: with both the send and the cancellation ready, a
// select would pick the send about half of the time, and a consumer could
// read a revision's closing fragment after one before it was dropped.
func TestWatcher_NoFragmentFollowsAnOverflow(t *testing.T) {
	w := newWatcher(1, []byte("p/"), nil, WatchOptions{FragmentBytes: 1}, 1, context.Background())
	w.deliver(threeEvents(5)) // first fragment queued, second overflows
	if !errors.Is(w.Err(), ErrWatcherOverflow) {
		t.Fatalf("Err = %v, want overflow", w.Err())
	}
	if first := <-w.events; !first.Fragment {
		t.Fatalf("first response = %+v, want the first fragment", first)
	}
	// The consumer has freed the slot: the closing fragment must not land.
	for i := 0; i < 200; i++ {
		if w.enqueue(WatchResponse{Revision: 5}) {
			t.Fatalf("attempt %d: a response was queued after the overflow", i)
		}
	}
	w.deliver(threeEvents(6))
	if n := len(w.events); n != 0 {
		t.Fatalf("%d responses queued after the overflow, want none", n)
	}
}

// A failed replay delivers nothing staged: neither a progress answer nor a
// live event above the replay floor, which a client could resume past the
// history's gap from.
func TestWatcher_FailedReplayDropsStagedEvents(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{StartRevision: 2}, 8, context.Background())
	w.beginReplay()
	w.send(WatchResponse{Revision: 9, Events: threeEvents(9).Events[:1]})
	w.send(WatchResponse{Revision: 9, Progress: true})
	w.finishReplay(true)
	if n := len(w.events); n != 0 {
		t.Fatalf("%d responses delivered after a failed replay, want none (%+v)", n, <-w.events)
	}
	if w.ctx.Err() == nil {
		t.Fatal("watcher still live after a failed replay")
	}
	w.send(WatchResponse{Revision: 10, Events: threeEvents(10).Events[:1]})
	if n := len(w.events); n != 0 {
		t.Fatalf("a live event reached the cancelled watcher")
	}
}

// A watch other than a revision stream (REST, gRPC, QUIC, unix, MCP) keeps
// one response per event: a transport that frames each response whole must
// not receive a transaction's events as one frame.
func TestHub_Publish_NativeWatchKeepsOneResponsePerEvent(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	h.Publish(7, []Change{put("p/a", 7), put("p/b", 7)})
	got := collectN(t, w, 2)
	for i, r := range got {
		if r.Revision != 7 || len(r.Events) != 1 || r.Fragment {
			t.Fatalf("response %d = %+v, want one event of revision 7", i, r)
		}
	}
}

// With no watch registered Publish still notifies its revision, so a watch
// created next is created at it.
func TestHub_Publish_EmptyHubNotifies(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.Publish(4, []Change{put("p/a", 3), put("p/b", 4)})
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
}

// A watch counts as registered before its registration releases pubMu, so a
// Publish that takes pubMu next finds it and does not take the empty-hub
// fast path past it.
func TestHub_RegistrationCountedUnderPublicationLock(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()
	h.pubMu.Lock()
	n := h.watchCount.Load()
	h.pubMu.Unlock()
	if n != 1 {
		t.Fatalf("WatchCount under pubMu = %d, want 1", n)
	}
	h.Publish(2, []Change{put("k", 2)})
	if got := collectN(t, w, 1)[0]; got.Revision != 2 {
		t.Fatalf("response = %+v, want revision 2", got)
	}
}

// opaqueWatcher is a watcher that cannot say the revision it was created at.
type opaqueWatcher struct{ readyWatcher }

// A wrapper keeps "unknown" unknown: wrapping a watcher that cannot report
// its created revision reports none, never a successful zero, so the caller
// takes its fallback.
func TestGuarded_CreatedRevisionKeepsAvailability(t *testing.T) {
	ended := make(chan struct{})
	g := NewGuarded(&opaqueWatcher{readyWatcher{events: make(chan WatchResponse)}}, ended, func() error { return nil })
	defer g.Close()
	if rev, ok := CreatedRevision(g); ok {
		t.Fatalf("CreatedRevision = %d, true; want unknown", rev)
	}
	h := NewHub()
	defer h.Close()
	h.MarkNotified(6)
	inner, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	g2 := NewGuarded(inner, ended, func() error { return nil })
	defer g2.Close()
	if rev, ok := CreatedRevision(g2); !ok || rev != 6 {
		t.Fatalf("CreatedRevision = %d, %v; want 6, true", rev, ok)
	}
}

// The revision-stream option is internal: watchrev hands it over, and a
// resolved WatchOptions says whether it was given.
func TestRevisionStreamOptionIsInternal(t *testing.T) {
	if !watchrev.Asked(ApplyWatchOptions([]WatchOption{revisionStream()})) {
		t.Fatal("watchrev.Asked = false for the revision-stream option")
	}
	if watchrev.Asked(ApplyWatchOptions(nil)) {
		t.Fatal("watchrev.Asked = true with no option")
	}
}
