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
)

// heldReplay opens a prefix watch from revision 1 with WithProgressNotify
// whose replay, of the one change at revision 1, is held until the returned
// release is called.
func heldReplay(t *testing.T, opts ...WatchOption) (*Hub, *watcher, func()) {
	t.Helper()
	gate := make(chan struct{})
	h := NewHub()
	h.SetHistory(&fakeHistory{
		current: 1,
		changes: []fakeChange{{rev: 1, key: "p/a", value: "a"}},
		gate:    gate,
		firstN:  1,
	})
	h.MarkNotified(1)
	w, err := h.WatchPrefix(context.Background(), "p/", append(opts, WithStartRevision(1), WithProgressNotify())...)
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return h, w.(*watcher), func() { close(gate) }
}

// TestHub_Publish_PostReplayMarkWaitsForTheWholeRevision: a replay that
// finishes while Publish is between the two events of a transaction sends its
// progress mark after the second event, never between them, and the watch
// still gets one response per event.
func TestHub_Publish_PostReplayMarkWaitsForTheWholeRevision(t *testing.T) {
	h, w, release := heldReplay(t)

	stopped := false
	h.afterPublishSend = func() {
		if stopped {
			return
		}
		stopped = true
		release()
		// The replay goroutine ends here only if it sends its mark without
		// waiting for the batch; the timer bounds the wait when it does wait.
		select {
		case <-w.replayDone:
		case <-time.After(100 * time.Millisecond):
		}
	}
	h.Publish(2, []Change{put("p/a", 2), put("p/b", 2)})

	got := collectN(t, w, 5)
	if !got[0].Created || got[1].Revision != 1 || len(got[1].Events) != 1 {
		t.Fatalf("responses = %+v, want Created, then revision 1", got)
	}
	for i, key := range []string{"p/a", "p/b"} {
		r := got[i+2]
		if r.Progress || r.Revision != 2 || len(r.Events) != 1 || string(r.Events[0].Kv.Key) != key {
			t.Fatalf("response %d = %+v, want the event of %s at revision 2; all: %+v", i+2, r, key, got)
		}
	}
	if !got[4].Progress || got[4].Revision != 2 {
		t.Fatalf("last response = %+v, want progress at 2", got[4])
	}
}

// TestWatch_PostReplayMark_NotRaisedToAnUnnotifiedRevision: on a hub told of
// changes one at a time, a replay that finishes between the two changes of a
// revision marks its own boundary, not the revision still being delivered.
func TestWatch_PostReplayMark_NotRaisedToAnUnnotifiedRevision(t *testing.T) {
	h, w, release := heldReplay(t)

	a, b := put("p/a", 2), put("p/b", 2)
	h.NotifyPut(a.Key, a.KV, nil)
	release()
	<-w.replayDone
	h.NotifyPut(b.Key, b.KV, nil)
	h.MarkNotified(2)

	got := collectN(t, w, 5) // Created, 1, a at 2, the mark, b at 2
	if !got[3].Progress || got[3].Revision != 1 {
		t.Fatalf("mark = %+v, want progress at 1, below the revision still being delivered", got[3])
	}
	if got[4].Revision != 2 || string(got[4].Events[0].Kv.Key) != "p/b" {
		t.Fatalf("last response = %+v, want p/b at 2", got[4])
	}
}

// TestWatch_PostReplayMark_NeverBelowAnEarlierMark: a progress request
// answered at the end of the replay is ahead of the replay's boundary; the
// mark that follows it does not go back to the boundary.
func TestWatch_PostReplayMark_NeverBelowAnEarlierMark(t *testing.T) {
	h, w, release := heldReplay(t)

	h.Publish(3, []Change{put("other", 3)})
	RequestProgress(w) // staged behind the replay, at 3
	release()

	got := collectN(t, w, 4) // Created, 1, the answer, the mark
	for _, r := range got[2:] {
		if !r.Progress || r.Revision != 3 {
			t.Fatalf("responses = %+v, want both progress marks at 3", got)
		}
	}
}

// TestWatcher_DeliverMark_NeverGoesBack: a mark computed before a later one
// was sent is raised to it.
func TestWatcher_DeliverMark_NeverGoesBack(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{ProgressNotify: true}, 4, context.Background())
	defer w.cancel()
	w.deliverMark(5, 5)
	w.deliverMark(3, 3)
	for _, r := range collectN(t, w, 2) {
		if !r.Progress || r.Revision != 5 {
			t.Fatalf("mark = %+v, want progress at 5", r)
		}
	}
}
