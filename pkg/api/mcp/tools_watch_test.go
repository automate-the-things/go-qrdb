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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// idleHistory is a history at revision rev that holds no change.
type idleHistory struct{ rev int64 }

func (h idleHistory) CurrentRevision() int64              { return h.rev }
func (h idleHistory) CompactedRevision(_, _ []byte) int64 { return 0 }
func (h idleHistory) Replay(int64, int64, func([]byte) bool, bool, func(*watch.Event) bool) error {
	return nil
}

// TestHandleWatch_NextRevision: a result names the start_revision that
// continues it without a gap, also when the call named none and collected
// nothing. A hub that keeps no history has none to name.
func TestHandleWatch_NextRevision(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hist  watch.HistoryReplayer
		rev   int64
		start int64
		want  int64
	}{
		{name: "from the current revision", hist: idleHistory{rev: 7}, rev: 7, want: 8},
		{name: "from an empty store", hist: idleHistory{}, want: 1},
		{name: "from a named revision ahead of the store", hist: idleHistory{rev: 7}, rev: 7, start: 9, want: 9},
		{name: "no history", want: 0},
	} {
		for _, prefix := range []bool{false, true} {
			hub := watch.NewHub()
			if tc.hist != nil {
				hub.AttachHistory(tc.hist, tc.rev)
			}
			args := map[string]any{"key": "k", "prefix": prefix, "timeout_seconds": 0.05}
			if tc.start > 0 {
				args["start_revision"] = float64(tc.start)
			}
			res, err := handleWatch(service.NewWatchService(hub))(context.Background(), makeReq(args))
			if err != nil {
				t.Fatalf("%s, prefix %v: %v", tc.name, prefix, err)
			}
			var got watchResult
			if err := json.Unmarshal([]byte(resultText(t, res)), &got); err != nil {
				t.Fatalf("%s: decoding the result: %v", tc.name, err)
			}
			if got.NextRevision != tc.want {
				t.Errorf("%s, prefix %v: next_revision = %d, want %d", tc.name, prefix, got.NextRevision, tc.want)
			}
			hub.Close()
		}
	}
}

// ---------------------------------------------------------------------------
// start_revision threading
// ---------------------------------------------------------------------------

// TestHandleWatch_StartRevisionThreaded verifies the start_revision tool
// argument reaches the service layer as watch.WithStartRevision.
func TestHandleWatch_StartRevisionThreaded(t *testing.T) {
	var gotOpts watch.WatchOptions
	ch := make(chan watch.WatchResponse)
	close(ch)
	svc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, opts ...watch.WatchOption) (watch.Watcher, error) {
			gotOpts = watch.ApplyWatchOptions(opts)
			return &mockWatcher{eventsCh: ch, watchID: 1}, nil
		},
	}
	handler := handleWatch(svc)

	_, err := handler(context.Background(), makeReq(map[string]any{
		"key":             "k1",
		"start_revision":  float64(42),
		"timeout_seconds": float64(0.1),
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotOpts.StartRevision != 42 {
		t.Fatalf("StartRevision = %d, want 42", gotOpts.StartRevision)
	}
}

// TestHandleWatch_StartRevisionThreaded_Prefix mirrors the above for the
// prefix-watch path.
func TestHandleWatch_StartRevisionThreaded_Prefix(t *testing.T) {
	var gotOpts watch.WatchOptions
	ch := make(chan watch.WatchResponse)
	close(ch)
	svc := &mockWatchService{
		watchPrefixFn: func(_ context.Context, _ string, opts ...watch.WatchOption) (watch.Watcher, error) {
			gotOpts = watch.ApplyWatchOptions(opts)
			return &mockWatcher{eventsCh: ch, watchID: 1}, nil
		},
	}
	handler := handleWatch(svc)

	_, err := handler(context.Background(), makeReq(map[string]any{
		"key":             "prefix/",
		"prefix":          true,
		"start_revision":  float64(7),
		"timeout_seconds": float64(0.1),
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotOpts.StartRevision != 7 {
		t.Fatalf("StartRevision = %d, want 7", gotOpts.StartRevision)
	}
}

// ---------------------------------------------------------------------------
// Mid-stream cancellation (Events() closes with a non-nil watcher.Err())
// ---------------------------------------------------------------------------

// TestHandleWatch_MidStreamCompacted exercises the case where the hub
// evicts a replaying watcher mid-collection because compaction raced past
// the requested start revision (hub.startReplay's fail-closed path):
// Events() closes with watcher.Err() carrying watch.ErrCompacted. The
// handler must surface this as a tool failure (so the SDK client's
// classification sees it), not silently return a truncated snapshot as if
// nothing happened.
func TestHandleWatch_MidStreamCompacted(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch)
	watcher := &mockWatcher{eventsCh: ch, watchID: 9, watchErr: watch.ErrCompacted}
	svc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	handler := handleWatch(svc)

	_, err := handler(context.Background(), makeReq(map[string]any{
		"key":             "k1",
		"start_revision":  float64(1),
		"timeout_seconds": float64(1),
	}))
	if err == nil {
		t.Fatal("expected an error from a mid-stream watcher failure")
	}
	var toolErr *ToolError
	if !errors.As(err, &toolErr) {
		t.Fatalf("expected *ToolError, got %T: %v", err, err)
	}
	if !errors.Is(toolErr, watch.ErrCompacted) {
		t.Fatalf("expected the ToolError to wrap watch.ErrCompacted, got: %v", toolErr)
	}
}

// TestHandleWatch_MidStreamNoError verifies a plain, error-free channel
// close (the ordinary end-of-collection-window case) still returns a normal
// (non-error) snapshot result.
func TestHandleWatch_MidStreamNoError(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch)
	watcher := &mockWatcher{eventsCh: ch, watchID: 1}
	svc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	handler := handleWatch(svc)

	result, err := handler(context.Background(), makeReq(map[string]any{
		"key":             "k1",
		"timeout_seconds": float64(0.1),
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result == nil || result.IsError {
		t.Fatalf("expected a successful result, got: %+v", result)
	}
}

// ---------------------------------------------------------------------------
// Truncated replay must not overstate the reported cursor (#210)
// ---------------------------------------------------------------------------

// TestHandleWatch_TruncatedReplayDoesNotOverstateRevision is the tool-level
// reproducer from #210: a start-revision watch whose collection window
// expires before the replay delivers a single event must report a Revision
// the caller has actually been given something for — not the Created
// response's boundary. Before the fix, this handler took lastRevision
// straight from Created, so it reported revision:3 here despite Events being
// empty; an SDK poller resuming from revision+1 would then request
// start_revision=4 and permanently skip revisions 1-3, which never arrived
// on the wire. Revert the credit-from-Created line in tools_watch.go and
// this test fails with "revision = 3, want 0".
func TestHandleWatch_TruncatedReplayDoesNotOverstateRevision(t *testing.T) {
	// Buffered so the test can queue the Created response before the handler
	// starts reading — simulating a replay goroutine that got as far as
	// startReplay's Created send and then blocked (a slow store, exactly the
	// fault-injection shape docs/watch/engineering.md already prescribes)
	// for longer than the tool's collection window.
	ch := make(chan watch.WatchResponse, 1)
	ch <- watch.WatchResponse{WatchID: 1, Created: true, Revision: 3}
	watcher := &mockWatcher{eventsCh: ch, watchID: 1}
	svc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	handler := handleWatch(svc)

	result, err := handler(context.Background(), makeReq(map[string]any{
		"key":             "k",
		"start_revision":  float64(1),
		"timeout_seconds": float64(0.05),
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var got watchResult
	if jsonErr := json.Unmarshal([]byte(resultText(t, result)), &got); jsonErr != nil {
		t.Fatalf("decoding result: %v", jsonErr)
	}
	if len(got.Events) != 0 {
		t.Fatalf("got %d events, want 0 (the replay never delivered any): %+v", len(got.Events), got.Events)
	}
	if got.Revision != 0 {
		t.Fatalf("revision = %d, want 0: a truncated replay delivered nothing, so the cursor must not advance past what a resume would then skip", got.Revision)
	}
}

// TestHandleWatch_ProgressNotifyWatermarkCreditedAsRevision is the
// complement of the truncation test above: once a replay genuinely
// completes (finishReplay reached, opted in via WithProgressNotify — which
// this handler always requests for a start-revision watch), its Progress
// response IS trustworthy and must set Revision, including the all-idle case
// where the replay delivered zero events because nothing changed. Without
// this, a caller correctly refusing to trust Created would be unable to
// advance its cursor at all during idle periods.
func TestHandleWatch_ProgressNotifyWatermarkCreditedAsRevision(t *testing.T) {
	ch := make(chan watch.WatchResponse, 2)
	ch <- watch.WatchResponse{WatchID: 1, Created: true, Revision: 5}
	ch <- watch.WatchResponse{WatchID: 1, Progress: true, Revision: 5}
	watcher := &mockWatcher{eventsCh: ch, watchID: 1}
	svc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, opts ...watch.WatchOption) (watch.Watcher, error) {
			gotOpts := watch.ApplyWatchOptions(opts)
			if !gotOpts.ProgressNotify {
				t.Error("handleWatch must request WithProgressNotify for a start-revision watch")
			}
			return watcher, nil
		},
	}
	handler := handleWatch(svc)

	result, err := handler(context.Background(), makeReq(map[string]any{
		"key":             "k",
		"start_revision":  float64(1),
		"timeout_seconds": float64(0.05),
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var got watchResult
	if jsonErr := json.Unmarshal([]byte(resultText(t, result)), &got); jsonErr != nil {
		t.Fatalf("decoding result: %v", jsonErr)
	}
	if got.Revision != 5 {
		t.Fatalf("revision = %d, want 5 (from the Progress watermark)", got.Revision)
	}
}
