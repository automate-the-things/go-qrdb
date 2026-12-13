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

	"github.com/jeremyhahn/go-qrdb/internal/watchmode"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// put is a Change putting key at rev.
func put(key string, rev int64) Change {
	return Change{Type: EventPut, Key: []byte(key), KV: &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev}}
}

// noResponse fails when w delivers anything within a short wait.
func noResponse(t *testing.T, w Watcher, what string) {
	t.Helper()
	select {
	case resp := <-w.Events():
		t.Fatalf("%s: got %+v", what, resp)
	case <-time.After(30 * time.Millisecond):
	}
}

// TestHub_Publish_RevisionTravelsAsOneResponse: a batch's events of one
// revision reach a revision-stream watcher in one response, and the batch's
// revision is notified only once they are handed over.
func TestHub_Publish_RevisionTravelsAsOneResponse(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(watchmode.RevisionStream(context.Background()), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()

	h.Publish(8, []Change{put("p/a", 7), put("q/x", 7), put("p/b", 7), put("p/c", 8)})
	got := collectN(t, w, 2)
	if len(got[0].Events) != 2 || got[0].Revision != 7 || len(got[1].Events) != 1 || got[1].Revision != 8 {
		t.Fatalf("responses = %+v, want revision 7's two events in one response, then revision 8", got)
	}
	if n := h.notified.Load(); n != 8 {
		t.Fatalf("notified = %d, want 8", n)
	}
	RequestProgress(w)
	if p := collectN(t, w, 1)[0]; !p.Progress || p.Revision != 8 {
		t.Fatalf("progress = %+v, want 8", p)
	}
}

// TestHub_Publish_FragmentsALargeRevision: a revision's events beyond the
// watch's fragment limit are split, every part but the last marked Fragment.
func TestHub_Publish_FragmentsALargeRevision(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(watchmode.RevisionStream(context.Background()), "p/", WithFragment(1))
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	h.Publish(3, []Change{put("p/a", 3), put("p/b", 3)})
	got := collectN(t, w, 2)
	if !got[0].Fragment || got[1].Fragment || got[0].Revision != 3 || got[1].Revision != 3 {
		t.Fatalf("responses = %+v, want two fragments of revision 3", got)
	}
}

// TestHub_Publish_NativeWatchGetsOneResponsePerEvent: a watch that is not a
// revision stream -- a native, REST or SDK watch -- keeps one response per
// event, so a transport that writes a response whole is never handed a
// multi-key transaction as one response larger than any of its events.
func TestHub_Publish_NativeWatchGetsOneResponsePerEvent(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	h.Publish(7, []Change{put("p/a", 7), put("p/b", 7)})
	got := collectN(t, w, 2)
	for _, resp := range got {
		if len(resp.Events) != 1 || resp.Revision != 7 || resp.Fragment {
			t.Fatalf("responses = %+v, want one response per event of revision 7", got)
		}
	}
}

// TestHub_Publish_EmptyHubOnlyAdvancesNotified: with no watch registered a
// batch touches no shard and still advances the notified revision, and a
// watch registered after it is created at that revision and handed the next
// batch.
func TestHub_Publish_EmptyHubOnlyAdvancesNotified(t *testing.T) {
	h := NewHub()
	defer h.Close()
	// A held shard lock would block a Publish that scanned the shards.
	sh := h.shards[0]
	sh.mu.Lock()
	done := make(chan struct{})
	go func() {
		h.Publish(4, []Change{put("p/a", 4)})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		sh.mu.Unlock()
		t.Fatal("Publish on an empty hub scanned the shards")
	}
	sh.mu.Unlock()
	if n := h.notified.Load(); n != 4 {
		t.Fatalf("notified = %d, want 4", n)
	}
	w, err := h.WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	if rev, ok := CreatedRevision(w); !ok || rev != 4 {
		t.Fatalf("CreatedRevision = %d, %v, want 4, true", rev, ok)
	}
	h.Publish(5, []Change{put("p/b", 5)})
	if got := collectN(t, w, 1)[0]; got.Revision != 5 {
		t.Fatalf("response = %+v, want revision 5", got)
	}
}

// TestHub_Publish_ProgressWaitsForTheWholeBatch: a progress request made
// while a batch is being handed out is answered only after the batch, at its
// revision -- never between two of its events.
func TestHub_Publish_ProgressWaitsForTheWholeBatch(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()

	// A batch mid-publication holds pubMu for writing.
	h.pubMu.Lock()
	h.forEachMatch([]byte("p/a"), func(wr *watcher) {
		resp, _ := eventResponse(wr, EventPut, put("p/a", 4).KV, nil)
		wr.send(resp)
	})
	done := make(chan struct{})
	go func() {
		RequestProgress(w)
		close(done)
	}()
	if got := collectN(t, w, 1)[0]; got.Progress {
		t.Fatalf("first response = %+v, want the event", got)
	}
	noResponse(t, w, "progress answered mid-batch")
	h.forEachMatch([]byte("p/b"), func(wr *watcher) {
		resp, _ := eventResponse(wr, EventPut, put("p/b", 5).KV, nil)
		wr.send(resp)
	})
	h.MarkNotified(5)
	h.pubMu.Unlock()
	<-done
	got := collectN(t, w, 2)
	if got[0].Revision != 5 || !got[1].Progress || got[1].Revision != 5 {
		t.Fatalf("responses = %+v, want the batch's last event, then progress at 5", got)
	}
}

// TestHub_Publish_RegistrationWaitsForTheWholeBatch: a watch registering
// while a batch is being handed out registers after it, created at the
// batch's revision, so the revision it reports is one from which every later
// change reaches it.
func TestHub_Publish_RegistrationWaitsForTheWholeBatch(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.MarkNotified(3)

	h.pubMu.Lock()
	type opened struct {
		w   Watcher
		err error
	}
	ch := make(chan opened, 1)
	go func() {
		w, err := h.Watch(context.Background(), "k")
		ch <- opened{w, err}
	}()
	select {
	case o := <-ch:
		t.Fatalf("watch registered mid-batch: %+v", o)
	case <-time.After(30 * time.Millisecond):
	}
	h.MarkNotified(4)
	h.pubMu.Unlock()
	o := <-ch
	if o.err != nil {
		t.Fatalf("Watch: %v", o.err)
	}
	defer o.w.Close()
	if rev, _ := CreatedRevision(o.w); rev != 4 {
		t.Fatalf("CreatedRevision = %d, want 4, the batch's revision", rev)
	}
}

// TestHub_AttachHistory_RegistrationWaitsForRecovery: a watch registering
// while a recovery cancels the hub's watches registers after the recovered
// revision is published: it is neither left alive below that revision nor
// cancelled for a recovery it did not live across.
func TestHub_AttachHistory_RegistrationWaitsForRecovery(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.MarkNotified(5)
	old, err := h.Watch(watchmode.RevisionStream(context.Background()), "a")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer old.Close()

	compactedRead := make(chan int64)
	attached := make(chan struct{})
	go func() {
		h.AttachHistory(&fakeHistory{current: 9, compacted: 2, compactedRead: compactedRead}, 9)
		close(attached)
	}()
	// Wait until AttachHistory holds pubMu, cancelling the old watch.
	deadline := time.Now().Add(3 * time.Second)
	for h.pubMu.TryRLock() {
		h.pubMu.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("recovery never took pubMu")
		}
		time.Sleep(time.Millisecond)
	}
	ch := make(chan Watcher, 1)
	go func() {
		w, werr := h.Watch(watchmode.RevisionStream(context.Background()), "b")
		if werr != nil {
			t.Errorf("Watch: %v", werr)
		}
		ch <- w
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case w := <-ch:
		t.Fatalf("watch registered mid-recovery: %v", w)
	default:
	}
	<-compactedRead
	<-attached
	w := <-ch
	defer w.Close()
	if rev, _ := CreatedRevision(w); rev != 9 {
		t.Fatalf("CreatedRevision = %d, want the recovered 9", rev)
	}
	if err := w.Err(); err != nil {
		t.Fatalf("watch registered after the recovery was ended: %v", err)
	}
}

// TestWatcher_ProgressNeverMovesBackwards: a progress response read at an
// older notified revision, queued after one at a newer revision, reports the
// newer one.
func TestWatcher_ProgressNeverMovesBackwards(t *testing.T) {
	h := NewHub()
	defer h.Close()
	w, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()
	hw := w.(*watcher)
	hw.deliverProgress(WatchResponse{WatchID: int64(hw.id), Revision: 6, Progress: true})
	hw.deliverProgress(WatchResponse{WatchID: int64(hw.id), Revision: 5, Progress: true})
	got := collectN(t, w, 2)
	if got[0].Revision != 6 || got[1].Revision != 6 {
		t.Fatalf("progress revisions = %d, %d; want 6, 6", got[0].Revision, got[1].Revision)
	}
}
