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

// revEvents is a response of n put events at rev.
func revEvents(rev int64, n int) WatchResponse {
	resp := WatchResponse{Revision: rev}
	for i := 0; i < n; i++ {
		key := []byte{'k', byte('a' + i)}
		resp.Events = append(resp.Events, &Event{Type: EventPut, Kv: &kv.KeyValue{Key: key, Value: []byte("v"), ModRevision: rev}})
	}
	return resp
}

// TestWatcher_CancelledWatcherQueuesNothing: once a watcher is cancelled --
// an overflow dropped a fragment -- no later part is queued, even with a
// free slot: a select between the slot and the done context would pick the
// slot half the time and hand the client the closing part of a revision one
// of whose parts it never gets.
func TestWatcher_CancelledWatcherQueuesNothing(t *testing.T) {
	for i := 0; i < 64; i++ {
		w := newWatcher(1, []byte("k"), nil, WatchOptions{}, 4, context.Background())
		w.cancel()
		w.deliver(revEvents(3, 1))
		if n := len(w.events); n != 0 {
			t.Fatalf("cancelled watcher queued %d responses, want none", n)
		}
	}
}

// TestWatcher_OverflowEndsTheFragmentSequence: a fragment dropped by an
// overflow ends the revision's sequence -- its closing part never follows --
// and the watcher ends with ErrWatcherOverflow.
func TestWatcher_OverflowEndsTheFragmentSequence(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{FragmentBytes: 1}, 1, context.Background())
	w.deliver(revEvents(3, 3))
	if n := len(w.events); n != 1 {
		t.Fatalf("queued %d parts, want only the first", n)
	}
	if first := <-w.events; !first.Fragment {
		t.Fatalf("first part = %+v, want Fragment set", first)
	}
	// The slot is free again: nothing more of the revision may arrive.
	w.deliver(revEvents(4, 1))
	if n := len(w.events); n != 0 {
		t.Fatalf("queued %d responses after the overflow, want none", n)
	}
	if !errors.Is(w.Err(), ErrWatcherOverflow) {
		t.Fatalf("Err = %v, want ErrWatcherOverflow", w.Err())
	}
}

// TestWatcher_FailedReplayDeliversNothingStaged: a replay that failed hands
// over none of the live events staged behind it -- they lie above history it
// never delivered, and a client that saw one could resume past the gap -- nor
// any staged progress, and cancels the watcher.
func TestWatcher_FailedReplayDeliversNothingStaged(t *testing.T) {
	w := newWatcher(1, []byte("k"), nil, WatchOptions{StartRevision: 2}, 8, context.Background())
	w.beginReplay()
	w.send(revEvents(9, 1))
	w.staging = append(w.staging, WatchResponse{Revision: 9, Progress: true})
	w.finishReplay(true)
	if n := len(w.events); n != 0 {
		t.Fatalf("failed replay delivered %d staged responses, want none", n)
	}
	if w.ctx.Err() == nil {
		t.Fatal("failed replay left the watcher live")
	}
	// A live event after the failure is not delivered either.
	w.send(revEvents(10, 1))
	if n := len(w.events); n != 0 {
		t.Fatalf("delivered %d live responses after the failure, want none", n)
	}
}
