// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package watch

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// swapOnPrepare is a history replayer that runs onPrepare once, right after
// the hub's prepareReplay has read its compaction floor: the first point at
// which a start-revision watch has already looked at the hub's history but has
// not yet captured its replay boundary.
type swapOnPrepare struct {
	*fakeHistory
	once      sync.Once
	onPrepare func()
}

func (s *swapOnPrepare) CompactedRevision(key, rangeEnd []byte) int64 {
	floor := s.fakeHistory.CompactedRevision(key, rangeEnd)
	s.once.Do(s.onPrepare)
	return floor
}

func threeRevisionsOfK() *fakeHistory {
	return &fakeHistory{current: 3, changes: []fakeChange{
		{1, "k", false, "v1"},
		{2, "k", false, "v2"},
		{3, "k", false, "v3"},
	}}
}

// drainHistoryWatch reads w until its channel closes and fails the test if the
// watch syncs from a replay that did not cover its start revision: a Created
// response at revision 0, or a channel that stays open (the watch went live).
func drainHistoryWatch(t *testing.T, w Watcher) []WatchResponse {
	t.Helper()
	var got []WatchResponse
	deadline := time.After(3 * time.Second)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				return got
			}
			if resp.Created && resp.Revision == 0 {
				t.Errorf("start-revision watch reported Created at revision 0: it synced with nothing replayed")
			}
			got = append(got, resp)
		case <-deadline:
			t.Fatalf("start-revision watch is still open after its history was swapped mid-open: it went live with %d responses %+v and no error", len(got), got)
		}
	}
}

// TestWatch_StartRevision_HistoryDetachedAndReattachedMidOpen_FailsClosed pins
// the recovery interleave of #1804 round 10 F7: a snapshot recovery detaches
// history (SetHistory(nil)) after a start-revision watch has passed its
// compaction check, and attaches the replacement's (SetHistory(r)) after the
// watch registered but before its replay starts. The watch must not go live
// having replayed nothing; it fails closed with ErrStartRevisionUnsupported.
func TestWatch_StartRevision_HistoryDetachedAndReattachedMidOpen_FailsClosed(t *testing.T) {
	for _, prefix := range []bool{false, true} {
		name := "Watch"
		if prefix {
			name = "WatchPrefix"
		}
		t.Run(name, func(t *testing.T) {
			h := NewHub()
			replacement := threeRevisionsOfK()
			h.SetHistory(&swapOnPrepare{fakeHistory: threeRevisionsOfK(), onPrepare: func() { h.SetHistory(nil) }})
			h.beforeStartReplay = func() { h.SetHistory(replacement) }

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			open := h.Watch
			if prefix {
				open = h.WatchPrefix
			}
			w, err := open(ctx, "k", WithStartRevision(1))
			if err != nil {
				if !errors.Is(err, ErrStartRevisionUnsupported) {
					t.Fatalf("%s = %v, want a watcher or ErrStartRevisionUnsupported", name, err)
				}
				return
			}
			drainHistoryWatch(t, w)
			if err := w.Err(); !errors.Is(err, ErrStartRevisionUnsupported) {
				t.Fatalf("watch Err() = %v, want ErrStartRevisionUnsupported", err)
			}
		})
	}
}

// TestWatch_StartRevision_HistoryReplacedBeforeBoundary_FailsClosed: history is
// detached and the replacement attached between the watch's compaction check
// and its boundary capture. The watch replays from the replayer it checked,
// which no longer describes the store, so it fails closed rather than sync.
func TestWatch_StartRevision_HistoryReplacedBeforeBoundary_FailsClosed(t *testing.T) {
	h := NewHub()
	replacement := threeRevisionsOfK()
	h.SetHistory(&swapOnPrepare{fakeHistory: threeRevisionsOfK(), onPrepare: func() {
		h.SetHistory(nil)
		h.SetHistory(replacement)
	}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := h.Watch(ctx, "k", WithStartRevision(1))
	if err != nil {
		t.Fatalf("Watch = %v, want a watcher", err)
	}
	drainHistoryWatch(t, w)
	if err := w.Err(); !errors.Is(err, ErrStartRevisionUnsupported) {
		t.Fatalf("watch Err() = %v, want ErrStartRevisionUnsupported", err)
	}
}

// TestWatch_StartRevision_HistoryDetachedDuringReplay_FailsClosed: history is
// detached after the watch's boundary is fixed and its replay goroutine has
// started. The replay ran on a detached replayer, so the watch fails closed.
func TestWatch_StartRevision_HistoryDetachedDuringReplay_FailsClosed(t *testing.T) {
	h := NewHub()
	h.SetHistory(threeRevisionsOfK())
	h.afterBoundaryCapture = func() { h.SetHistory(nil) }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := h.Watch(ctx, "k", WithStartRevision(1))
	if err != nil {
		t.Fatalf("Watch = %v, want a watcher", err)
	}
	drainHistoryWatch(t, w)
	if err := w.Err(); !errors.Is(err, ErrStartRevisionUnsupported) {
		t.Fatalf("watch Err() = %v, want ErrStartRevisionUnsupported", err)
	}
}

// TestWatch_StartRevision_HistoryReattachedAfterSync_KeepsWatch: a SetHistory
// after the watch has synced does not touch it: the binding is checked once,
// when its replay ends.
func TestWatch_StartRevision_HistoryReattachedAfterSync_KeepsWatch(t *testing.T) {
	h := NewHub()
	h.SetHistory(threeRevisionsOfK())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := h.Watch(ctx, "k", WithStartRevision(1), WithProgressNotify())
	if err != nil {
		t.Fatalf("Watch = %v, want a watcher", err)
	}
	got := collectN(t, w, 5) // Created, three replayed events, Progress.
	if !got[0].Created || got[0].Revision != 3 {
		t.Fatalf("first response = %+v, want Created at revision 3", got[0])
	}
	if !got[4].Progress || got[4].Revision != 3 {
		t.Fatalf("last response = %+v, want Progress at revision 3", got[4])
	}

	h.SetHistory(nil)
	h.SetHistory(threeRevisionsOfK())
	h.NotifyPut([]byte("k"), &kv.KeyValue{Key: []byte("k"), Value: []byte("v4"), CreateRevision: 1, ModRevision: 4}, nil)
	live := collectN(t, w, 1)
	if len(live[0].Events) != 1 || live[0].Events[0].Kv.ModRevision != 4 {
		t.Fatalf("live response = %+v, want the put at revision 4", live[0])
	}
	if err := w.Err(); err != nil {
		t.Fatalf("watch Err() = %v after a SetHistory past sync, want nil", err)
	}
}
