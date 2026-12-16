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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// ---------------------------------------------------------------------------
// Post-replay Progress watermark (#210)
//
// Created's Revision is captured before a single historical event has been
// delivered, so a caller that treats it as a delivery watermark can resume
// past events a truncated collection never got to (pkg/api/mcp/tools_watch.go
// is exactly such a caller). Progress is the value that IS safe to resume
// from: startReplay only emits it after finishReplay has flushed every
// staged live event, and only when the caller opted in via
// WithProgressNotify — see hub.go's startReplay for the delivery-ordering
// argument.
// ---------------------------------------------------------------------------

func TestWatch_StartRevision_ProgressNotify_WatermarkAfterFullReplay(t *testing.T) {
	h := NewHub()
	h.SetHistory(&fakeHistory{
		current: 3,
		changes: []fakeChange{
			{1, "k", false, "v1"},
			{2, "k", false, "v2"},
			{3, "k", false, "v3"},
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, err := h.Watch(ctx, "k", WithStartRevision(1), WithProgressNotify())
	if err != nil {
		t.Fatal(err)
	}

	// Created, rev1, rev2, rev3, then the post-replay watermark.
	got := collectN(t, w, 5)
	if !got[0].Created || got[0].Revision != 3 {
		t.Fatalf("first response = %+v, want Created with revision 3", got[0])
	}
	for i, wantRev := range []int64{1, 2, 3} {
		r := got[i+1]
		if r.Created || r.Progress || len(r.Events) != 1 || r.Revision != wantRev {
			t.Fatalf("response[%d] = %+v, want a plain event at revision %d", i+1, r, wantRev)
		}
	}
	last := got[4]
	if !last.Progress {
		t.Fatalf("last response = %+v, want Progress=true", last)
	}
	if last.Created {
		t.Fatalf("Progress response must not also claim Created: %+v", last)
	}
	if len(last.Events) != 0 {
		t.Fatalf("Progress response carried events, want none: %+v", last)
	}
	if last.Revision != 3 {
		t.Fatalf("Progress.Revision = %d, want 3 (the replay boundary)", last.Revision)
	}
}

// TestWatch_StartRevision_ProgressNotify_WatermarkOnEmptyReplay covers the
// idle case that motivates the whole mechanism: a replay with nothing to
// deliver must still let the caller's cursor advance, or a poller resuming
// from the same start_revision on every call never converges. Without the
// watermark, a caller that (correctly, post-#210) stops trusting Created
// would see zero events and be unable to distinguish "nothing changed" from
// "truncated mid-replay" — Progress is what tells them apart.
func TestWatch_StartRevision_ProgressNotify_WatermarkOnEmptyReplay(t *testing.T) {
	h := NewHub()
	h.SetHistory(&fakeHistory{current: 5}) // no changes recorded at all
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, err := h.Watch(ctx, "k", WithStartRevision(1), WithProgressNotify())
	if err != nil {
		t.Fatal(err)
	}

	got := collectN(t, w, 2) // Created, then Progress; no events in between.
	if !got[0].Created || got[0].Revision != 5 {
		t.Fatalf("first response = %+v, want Created with revision 5", got[0])
	}
	if !got[1].Progress || got[1].Revision != 5 || len(got[1].Events) != 0 {
		t.Fatalf("second response = %+v, want empty Progress at revision 5", got[1])
	}
}

// TestWatch_StartRevision_NoProgressNotify_NoWatermark verifies the opt-in
// gate: a replay caller that never asked for WithProgressNotify gets exactly
// the historical events and nothing else, so this is additive — no existing
// consumer of pkg/watch observes a new response type it didn't ask for.
func TestWatch_StartRevision_NoProgressNotify_NoWatermark(t *testing.T) {
	h := NewHub()
	h.SetHistory(&fakeHistory{
		current: 1,
		changes: []fakeChange{{1, "k", false, "v1"}},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, err := h.Watch(ctx, "k", WithStartRevision(1))
	if err != nil {
		t.Fatal(err)
	}

	got := collectN(t, w, 2) // Created, rev1 — and nothing more should follow.
	if !got[0].Created {
		t.Fatalf("first response not Created: %+v", got[0])
	}
	if got[1].Progress {
		t.Fatalf("unexpected Progress response with ProgressNotify unset: %+v", got[1])
	}

	select {
	case resp, ok := <-w.Events():
		if ok {
			t.Fatalf("unexpected extra response with ProgressNotify unset: %+v", resp)
		}
	case <-time.After(150 * time.Millisecond):
		// No third response arrived — the expected outcome.
	}
}

// TestWatch_StartRevision_ProgressNotify_NoWatermarkOnCompactionRace verifies
// the fail-closed path (replay raced by compaction) does NOT emit a Progress
// response — finishReplay is only reached on the success path, so a caller
// gating truncation-detection on "no Progress arrived" is not fooled by a
// terminal error masquerading as a clean, if quiet, completion.
func TestWatch_StartRevision_ProgressNotify_NoWatermarkOnCompactionRace(t *testing.T) {
	h := NewHub()
	fh := &fakeHistory{
		current: 3,
		changes: []fakeChange{{1, "k", false, "v1"}},
		gate:    make(chan struct{}),
		firstN:  1,
	}
	h.SetHistory(fh)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, err := h.Watch(ctx, "k", WithStartRevision(1), WithProgressNotify())
	if err != nil {
		t.Fatal(err)
	}

	// Compact past the start revision while the replay is blocked mid-scan,
	// then release it: startReplay's fail-closed branch fires. The write
	// happens-before the read in startReplay's goroutine via close(fh.gate)
	// (channel close happens-before the receive it unblocks), so this needs
	// no lock of its own.
	fh.compacted = 1
	close(fh.gate)

	deadline := time.After(3 * time.Second)
	var sawProgress bool
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				if sawProgress {
					t.Fatal("Progress response observed on a replay the hub failed closed")
				}
				return
			}
			if resp.Progress {
				sawProgress = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for the watcher to be evicted after the compaction race")
		}
	}
}

// TestWatch_StartRevision_ProgressNotify_NoWatermarkAfterOverflow: a replay
// that overflows the watcher's buffer cancels it, and no Progress follows the
// gap, even when the consumer has made room by the time the replay ends.
func TestWatch_StartRevision_ProgressNotify_NoWatermarkAfterOverflow(t *testing.T) {
	for i := 0; i < 20; i++ {
		h := NewHub(WithEventBufferSize(2))
		fh := &fakeHistory{current: 6, gate: make(chan struct{}), firstN: 3}
		for rev := int64(1); rev <= 6; rev++ {
			fh.changes = append(fh.changes, fakeChange{rev, "k", false, "v"})
		}
		h.SetHistory(fh)
		ctx, cancel := context.WithCancel(context.Background())
		w, err := h.Watch(ctx, "k", WithStartRevision(1), WithProgressNotify())
		if err != nil {
			t.Fatal(err)
		}
		// Created and revision 1 fill the buffer; revision 2 overflows it and
		// the replay stops at the gate.
		deadline := time.Now().Add(3 * time.Second)
		for w.Err() == nil {
			if time.Now().After(deadline) {
				t.Fatal("replay did not overflow the buffer")
			}
			time.Sleep(time.Millisecond)
		}
		<-w.Events()
		<-w.Events()
		close(fh.gate)
		for resp := range w.Events() {
			if resp.Progress {
				t.Fatalf("iteration %d: Progress %+v after the overflow", i, resp)
			}
		}
		if !errors.Is(w.Err(), ErrWatcherOverflow) {
			t.Fatalf("Err = %v, want ErrWatcherOverflow", w.Err())
		}
		cancel()
	}
}

// liveHistory is a HistoryReplayer safe for concurrent use, written as a test
// commits: add records a change and raises the current revision.
type liveHistory struct {
	mu      sync.Mutex
	current int64
	changes []fakeChange
}

func (l *liveHistory) add(rev int64, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.changes = append(l.changes, fakeChange{rev, key, false, "v"})
	if rev > l.current {
		l.current = rev
	}
}

func (l *liveHistory) CurrentRevision() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.current
}

func (l *liveHistory) CompactedRevision(_, _ []byte) int64 { return 0 }

func (l *liveHistory) Replay(startRev, endRev int64, keyMatch func([]byte) bool, _ bool, fn func(*Event) bool) error {
	l.mu.Lock()
	changes := append([]fakeChange(nil), l.changes...)
	l.mu.Unlock()
	for _, c := range changes {
		if c.rev < startRev || c.rev > endRev || !keyMatch([]byte(c.key)) {
			continue
		}
		if !fn(&Event{Type: EventPut, Kv: &kv.KeyValue{Key: []byte(c.key), Value: []byte(c.value), ModRevision: c.rev}}) {
			return nil
		}
	}
	return nil
}

// commit adds a change to history and notifies the hub of it, as a store
// does after a batch commits.
func (l *liveHistory) commit(h *Hub, rev int64, key string) {
	l.add(rev, key)
	h.NotifyPut([]byte(key), &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev}, nil)
}

// awaitProgress reads w until a Progress at or past rev and returns what it
// read, failing if the watch closes or nothing comes in time.
func awaitProgress(t *testing.T, w Watcher, rev int64) []WatchResponse {
	t.Helper()
	var got []WatchResponse
	deadline := time.After(3 * time.Second)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				t.Fatalf("watch closed (%v) before a Progress at %d; got %+v", w.Err(), rev, got)
			}
			got = append(got, resp)
			if resp.Progress && resp.Revision >= rev {
				return got
			}
		case <-deadline:
			t.Fatalf("no Progress at or past %d; got %+v", rev, got)
		}
	}
}

// TestWatch_LiveProgress_StartRevisionZero: a live-only watch with
// WithProgressNotify gets Progress during the live phase, past a write
// outside its range.
func TestWatch_LiveProgress_StartRevisionZero(t *testing.T) {
	h := NewHub(WithProgressInterval(5 * time.Millisecond))
	lh := &liveHistory{current: 5}
	h.SetHistory(lh)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := h.WatchPrefix(ctx, "app/", WithProgressNotify())
	if err != nil {
		t.Fatal(err)
	}
	lh.commit(h, 6, "other/x")
	for _, r := range awaitProgress(t, w, 6) {
		if len(r.Events) != 0 {
			t.Fatalf("event %+v on a watch whose range was not written", r)
		}
	}
}

// TestWatch_LiveProgress_StartRevisionPositive: after the replay's watermark,
// a start-revision watch keeps getting Progress as the store moves on.
func TestWatch_LiveProgress_StartRevisionPositive(t *testing.T) {
	h := NewHub(WithProgressInterval(5 * time.Millisecond))
	lh := &liveHistory{}
	lh.add(2, "app/a")
	lh.add(5, "other/x")
	h.SetHistory(lh)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := h.WatchPrefix(ctx, "app/", WithStartRevision(1), WithProgressNotify())
	if err != nil {
		t.Fatal(err)
	}
	got := awaitProgress(t, w, 5)
	if len(got) != 3 || len(got[1].Events) != 1 || got[1].Revision != 2 {
		t.Fatalf("got %+v, want Created, the event at 2, then Progress at 5", got)
	}
	lh.commit(h, 6, "other/y")
	awaitProgress(t, w, 6)
	lh.commit(h, 7, "app/b")
	got = awaitProgress(t, w, 7)
	if len(got) < 2 || len(got[0].Events) != 1 || got[0].Revision != 7 {
		t.Fatalf("got %+v, want the event at 7 before Progress at 7", got)
	}
}

// TestWatch_LiveProgress_NeverAheadOfDelivery: a revision of two keys in the
// range, of which only the first has been delivered, holds Progress below it
// until the second is delivered too.
func TestWatch_LiveProgress_NeverAheadOfDelivery(t *testing.T) {
	h := NewHub(WithProgressInterval(2 * time.Millisecond))
	lh := &liveHistory{current: 4}
	h.SetHistory(lh)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := h.WatchPrefix(ctx, "app/", WithProgressNotify())
	if err != nil {
		t.Fatal(err)
	}
	lh.commit(h, 5, "other/x")
	awaitProgress(t, w, 5)
	// Revision 6 commits two keys; the hub has been told of the first only.
	lh.add(6, "app/b")
	lh.commit(h, 6, "app/a")
	timeout := time.After(100 * time.Millisecond)
	for done := false; !done; {
		select {
		case resp := <-w.Events():
			if resp.Progress && resp.Revision >= 6 {
				t.Fatalf("Progress at %d while revision 6 is half delivered", resp.Revision)
			}
		case <-timeout:
			done = true
		}
	}
	h.NotifyPut([]byte("app/b"), &kv.KeyValue{Key: []byte("app/b"), Value: []byte("v"), ModRevision: 6}, nil)
	got := awaitProgress(t, w, 6)
	if len(got) < 2 || len(got[0].Events) != 1 || string(got[0].Events[0].Kv.Key) != "app/b" {
		t.Fatalf("got %+v, want the second event of revision 6 before Progress at 6", got)
	}
}
