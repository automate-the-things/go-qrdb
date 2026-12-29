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

	"github.com/jeremyhahn/go-qrdb/internal/watchrev"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// revisionStream is the internal revision-stream option the etcd listener
// applies (internal/watchrev).
func revisionStream() WatchOption { return watchrev.Stream.(WatchOption) }

// drainUntilClosed reads w until its channel closes and returns everything
// it delivered.
func drainUntilClosed(t *testing.T, w Watcher) []WatchResponse {
	t.Helper()
	var got []WatchResponse
	deadline := time.After(3 * time.Second)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				return got
			}
			got = append(got, resp)
		case <-deadline:
			t.Fatalf("watch did not end; delivered %+v", got)
		}
	}
}

// TestWatch_ReplayCompacted_DropsStagedProgress: a progress request held
// while a replay runs is not answered when compaction then fails the replay;
// the watch ends with the compaction and nothing vouching for its stream.
func TestWatch_ReplayCompacted_DropsStagedProgress(t *testing.T) {
	gate := make(chan struct{})
	fh := &fakeHistory{
		current: 3,
		changes: []fakeChange{{rev: 2, key: "k", value: "a"}, {rev: 3, key: "k", value: "b"}},
		gate:    gate,
		firstN:  1,
	}
	h := NewHub()
	h.SetHistory(fh)
	h.MarkNotified(3)
	w, err := h.Watch(context.Background(), "k", WithStartRevision(2))
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	RequestProgress(w) // staged: the replay is held at the gate
	fh.compacted = 3
	close(gate)

	for _, resp := range drainUntilClosed(t, w) {
		if resp.Progress {
			t.Fatalf("failed replay delivered progress %+v", resp)
		}
	}
	var compacted *CompactedError
	if !errors.As(w.Err(), &compacted) {
		t.Fatalf("Err = %v, want a compaction", w.Err())
	}
}

// TestWatch_FutureStartRevision_ProgressReportsStoreRevision: a watch from a
// revision beyond the store reports the store's notified revision as its
// progress, not the revision below its start that nothing has reached.
func TestWatch_FutureStartRevision_ProgressReportsStoreRevision(t *testing.T) {
	h := NewHub()
	h.SetHistory(&fakeHistory{current: 10})
	h.MarkNotified(10)
	w, err := h.Watch(context.Background(), "k", WithStartRevision(100))
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	RequestProgress(w)
	prog := nextNonCreated(t, w)
	if !prog.Progress || prog.Revision != 10 {
		t.Fatalf("progress = %+v, want Progress at revision 10", prog)
	}
}

// TestWatch_ProgressInsideBatch_NeverBelowQueuedEvent: a progress request
// made after a batch's event is queued and before the batch is marked
// notified reports at least that event's revision.
func TestWatch_ProgressInsideBatch_NeverBelowQueuedEvent(t *testing.T) {
	h := NewHub()
	h.MarkNotified(10)
	w, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	h.NotifyPut([]byte("k"), &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 11}, nil)
	RequestProgress(w) // before MarkNotified(11)
	h.MarkNotified(11)

	ev := nextNonCreated(t, w)
	if len(ev.Events) != 1 || ev.Revision != 11 {
		t.Fatalf("first response = %+v, want the event at 11", ev)
	}
	prog := nextNonCreated(t, w)
	if !prog.Progress || prog.Revision < 11 {
		t.Fatalf("progress = %+v, want Progress at revision 11 or later", prog)
	}
}

// replayHeldWithTxn opens a prefix watch from revision 2 whose replay is held
// mid-scan, commits a two-key revision 3 live, and releases the replay.
func replayHeldWithTxn(t *testing.T, opts ...WatchOption) Watcher {
	t.Helper()
	gate := make(chan struct{})
	fh := &fakeHistory{
		current: 2,
		changes: []fakeChange{{rev: 2, key: "p/a", value: "a"}},
		gate:    gate,
		firstN:  1,
	}
	h := NewHub()
	h.SetHistory(fh)
	h.MarkNotified(2)
	w, err := h.WatchPrefix(context.Background(), "p/", append(opts, WithStartRevision(2))...)
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	h.NotifyPut([]byte("p/a"), &kv.KeyValue{Key: []byte("p/a"), Value: []byte("x"), ModRevision: 3}, nil)
	h.NotifyPut([]byte("p/b"), &kv.KeyValue{Key: []byte("p/b"), Value: []byte("y"), ModRevision: 3}, nil)
	h.MarkNotified(3)
	close(gate)
	return w
}

// TestWatch_ReplayHandoff_TxnInOneResponse: a multi-key revision committed
// while the historical scan runs reaches a revision-stream watch in one
// response.
func TestWatch_ReplayHandoff_TxnInOneResponse(t *testing.T) {
	w := replayHeldWithTxn(t, revisionStream())
	got := collectN(t, w, 3) // Created, revision 2, revision 3
	if got[1].Revision != 2 || len(got[1].Events) != 1 {
		t.Fatalf("second response = %+v, want revision 2's event", got[1])
	}
	if got[2].Revision != 3 || len(got[2].Events) != 2 || got[2].Fragment {
		t.Fatalf("third response = %+v, want revision 3's two events in one response", got[2])
	}
}

// TestWatch_ReplayHandoff_TxnFragmented: the grouped revision is split by the
// watch's fragment limit, every part but the last marked Fragment.
func TestWatch_ReplayHandoff_TxnFragmented(t *testing.T) {
	w := replayHeldWithTxn(t, revisionStream(), WithFragment(1))
	got := collectN(t, w, 4) // Created, revision 2, two parts of revision 3
	if got[2].Revision != 3 || len(got[2].Events) != 1 || !got[2].Fragment {
		t.Fatalf("third response = %+v, want revision 3's first fragment", got[2])
	}
	if got[3].Revision != 3 || len(got[3].Events) != 1 || got[3].Fragment {
		t.Fatalf("fourth response = %+v, want revision 3's last fragment", got[3])
	}
}

// TestWatch_ReplayProgressRequests_Coalesce: progress requests made while a
// replay runs stage one answer, not one per request.
func TestWatch_ReplayProgressRequests_Coalesce(t *testing.T) {
	gate := make(chan struct{})
	fh := &fakeHistory{
		current: 3,
		changes: []fakeChange{{rev: 2, key: "k", value: "a"}, {rev: 3, key: "k", value: "b"}},
		gate:    gate,
		firstN:  1,
	}
	h := NewHub()
	h.SetHistory(fh)
	h.MarkNotified(3)
	w, err := h.Watch(context.Background(), "k", WithStartRevision(2))
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	for range 1000 {
		RequestProgress(w)
	}
	hw := w.(*watcher)
	hw.stagingMu.Lock()
	staged := len(hw.staging)
	hw.stagingMu.Unlock()
	if staged != 1 {
		t.Fatalf("staged responses after 1000 progress requests = %d, want 1", staged)
	}
	close(gate)

	got := collectN(t, w, 4) // Created, revision 2, revision 3, one progress
	if !got[3].Progress || got[3].Revision != 3 {
		t.Fatalf("fourth response = %+v, want one progress at 3", got[3])
	}
	select {
	case extra := <-w.Events():
		t.Fatalf("extra response %+v after the coalesced progress", extra)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestHub_AttachHistory_CancelsWatchesAcrossRevisionChange: attaching history
// at a revision other than the notified one cancels every registered watch
// that asked for it before the revision is published, with the new history's
// compaction floor for its keys; attaching at the same revision keeps them,
// and a watch that did not ask lives on.
func TestHub_AttachHistory_CancelsWatchesAcrossRevisionChange(t *testing.T) {
	h := NewHub()
	h.MarkNotified(5)
	w, err := h.Watch(context.Background(), "k", revisionStream())
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()
	native, err := h.WatchPrefix(context.Background(), "k")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer native.Close()

	h.AttachHistory(&fakeHistory{current: 5}, 5)
	if err := w.Err(); err != nil {
		t.Fatalf("attach at the notified revision ended the watch: %v", err)
	}
	h.AttachHistory(&fakeHistory{current: 9, compacted: 4}, 9)
	RequestProgress(w)
	for _, resp := range drainUntilClosed(t, w) {
		if resp.Progress {
			t.Fatalf("watch across the history replacement got progress %+v", resp)
		}
	}
	var compacted *CompactedError
	if !errors.As(w.Err(), &compacted) || compacted.CompactRevision != 4 {
		t.Fatalf("Err = %v, want compacted at the floor 4", w.Err())
	}
	if got := h.notified.Load(); got != 9 {
		t.Fatalf("notified = %d, want 9", got)
	}
	if err := native.Err(); err != nil {
		t.Fatalf("a watch that did not ask was ended: %v", err)
	}
}

// TestHub_AttachHistory_UncompactedWatchEndsRecovered: a watch cancelled by a
// recovery none of whose keys was compacted -- or with no history attached --
// ends with watchrev.ErrRecovered, never a compaction at the recovered revision.
func TestHub_AttachHistory_UncompactedWatchEndsRecovered(t *testing.T) {
	for _, tc := range []struct {
		name string
		r    HistoryReplayer
	}{
		{"uncompacted history", &fakeHistory{current: 9}},
		{"no history", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHub()
			h.MarkNotified(5)
			w, err := h.Watch(context.Background(), "k", revisionStream())
			if err != nil {
				t.Fatalf("Watch: %v", err)
			}
			defer w.Close()
			h.AttachHistory(tc.r, 9)
			drainUntilClosed(t, w)
			if !errors.Is(w.Err(), watchrev.ErrRecovered) {
				t.Fatalf("Err = %v, want watchrev.ErrRecovered", w.Err())
			}
		})
	}
}
