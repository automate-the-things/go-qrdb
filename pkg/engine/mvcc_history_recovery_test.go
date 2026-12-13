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

package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestMVCCHistory_RecoveryCancelsLiveWatchBeforeProgress: a snapshot
// recovery rebuilds the engine over a store at a later revision, reusing the
// hub. A watch live before it was handed none of the changes the snapshot
// carries, so it is cancelled before the recovered revision is published:
// no progress response may report that revision to it.
func TestMVCCHistory_RecoveryCancelsLiveWatchBeforeProgress(t *testing.T) {
	hub := watch.NewHub()
	defer hub.Close()
	eng, stg := newMVCCEngine(t, WithMVCCWatchHub(hub))
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte("k"), []byte("v0"), 0)})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// The snapshot's store: three revisions the live watch never saw.
	src, srcStg := newMVCCEngine(t)
	defer func() { _ = srcStg.Close() }()
	defer func() { _ = src.Close(context.Background()) }()
	applyMVCCEntries(t, src, []sm.Entry{
		mvccPutEntry(1, []byte("k"), []byte("a"), 0),
		mvccPutEntry(2, []byte("k"), []byte("b"), 0),
		mvccPutEntry(3, []byte("k"), []byte("c"), 0),
	})
	recovered, err := NewMVCCEngine(srcStg, WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine over the recovered store: %v", err)
	}
	rev := recovered.Store().CurrentRevision()
	if rev <= 1 {
		t.Fatalf("recovered revision = %d, want above the live watch's 1", rev)
	}
	watch.RequestProgress(w)

	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				var compacted *watch.CompactedError
				if !errors.As(w.Err(), &compacted) || compacted.CompactRevision != rev {
					t.Fatalf("watch ended with %v, want compacted at %d", w.Err(), rev)
				}
				return
			}
			if resp.Progress {
				t.Fatalf("live watch across the recovery got progress %+v", resp)
			}
		case <-time.After(committedTestWait):
			t.Fatal("live watch was not cancelled by the recovery")
		}
	}
}

// TestMVCCHistory_ReattachAtSameRevisionKeepsWatch: an engine rebuilt over a
// store at the revision the hub already notified replaced nothing, and its
// watches carry on.
func TestMVCCHistory_ReattachAtSameRevisionKeepsWatch(t *testing.T) {
	hub := watch.NewHub()
	defer hub.Close()
	eng, stg := newMVCCEngine(t, WithMVCCWatchHub(hub))
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte("k"), []byte("v0"), 0)})

	w, err := hub.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()
	if _, err := NewMVCCEngine(stg, WithMVCCWatchHub(hub)); err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	watch.RequestProgress(w)
	select {
	case resp, ok := <-w.Events():
		if !ok || !resp.Progress || resp.Revision != 1 {
			t.Fatalf("response = %+v (open %v, err %v), want progress at 1", resp, ok, w.Err())
		}
	case <-time.After(committedTestWait):
		t.Fatal("no progress response")
	}
}
