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

	"github.com/jeremyhahn/go-qrdb/internal/watchhook"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// etcdSemantics is the etcd listener's watch option (internal/watchhook):
// among other things, a snapshot recovery cancels the watch.
func etcdSemantics() watch.WatchOption {
	return watchhook.EtcdSemantics.(func() watch.WatchOption)()
}

// recoverOver opens a watch on key with opts on a hub, then rebuilds an
// engine on that hub over a store three revisions later -- a snapshot
// recovery -- whose key prefix "acme/app/" was compacted at floor (none when
// floor is 0). It returns the watch and the recovered revision.
func recoverOver(t *testing.T, key string, floor int64, opts ...watch.WatchOption) (watch.Watcher, int64) {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	eng, stg := newMVCCEngine(t, WithMVCCWatchHub(hub))
	t.Cleanup(func() { _ = stg.Close() })
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte(key), []byte("v0"), 0)})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w, err := hub.Watch(ctx, key, opts...)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// The snapshot's store: three revisions the live watch never saw.
	src, srcStg := newMVCCEngine(t)
	t.Cleanup(func() { _ = srcStg.Close() })
	t.Cleanup(func() { _ = src.Close(context.Background()) })
	applyMVCCEntries(t, src, []sm.Entry{
		mvccPutEntry(1, []byte(key), []byte("a"), 0),
		mvccPutEntry(2, []byte(key), []byte("b"), 0),
		mvccPutEntry(3, []byte(key), []byte("c"), 0),
	})
	if floor > 0 {
		if err := src.Store().CompactPrefix([]byte("acme/app/"), floor); err != nil {
			t.Fatalf("CompactPrefix: %v", err)
		}
	}
	recovered, err := NewMVCCEngine(srcStg, WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine over the recovered store: %v", err)
	}
	rev := recovered.Store().CurrentRevision()
	if rev <= 1 {
		t.Fatalf("recovered revision = %d, want above the live watch's 1", rev)
	}
	return w, rev
}

// awaitRecoveryEnd asks w for progress and waits for it to end, failing on
// any progress response first; it returns the watch's error.
func awaitRecoveryEnd(t *testing.T, w watch.Watcher) error {
	t.Helper()
	watch.RequestProgress(w)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				return w.Err()
			}
			if resp.Progress {
				t.Fatalf("live watch across the recovery got progress %+v", resp)
			}
		case <-time.After(committedTestWait):
			t.Fatal("live watch was not cancelled by the recovery")
		}
	}
}

// TestMVCCHistory_RecoveryCancelsLiveWatchBeforeProgress: a snapshot
// recovery rebuilds the engine over a store at a later revision, reusing the
// hub. A watch that asked to be cancelled on recovery was handed none of the
// changes the snapshot carries, so it is cancelled before the recovered
// revision is published: no progress response may report that revision to
// it. Nothing of its keys was compacted, so it ends with the recovered error,
// never a compaction at the recovered revision.
func TestMVCCHistory_RecoveryCancelsLiveWatchBeforeProgress(t *testing.T) {
	w, _ := recoverOver(t, "acme/app/k", 0, etcdSemantics())
	err := awaitRecoveryEnd(t, w)
	var ce *watch.CompactedError
	if err == nil || errors.As(err, &ce) {
		t.Fatalf("watch ended with %v, want the recovered (not compacted) error", err)
	}
}

// TestMVCCHistory_RecoveryReportsTheKeysCompactionFloor: a watch cancelled by
// a recovery whose keys were compacted ends with the recovered history's
// compaction floor for its keys -- the revision its client can watch again
// from -- and not the recovered revision, which would skip what lies between.
func TestMVCCHistory_RecoveryReportsTheKeysCompactionFloor(t *testing.T) {
	w, rev := recoverOver(t, "acme/app/k", 2, etcdSemantics())
	err := awaitRecoveryEnd(t, w)
	var compacted *watch.CompactedError
	if !errors.As(err, &compacted) || compacted.CompactRevision != 2 {
		t.Fatalf("watch ended with %v, want compacted at the floor 2 (recovered revision %d)", err, rev)
	}
}

// TestMVCCHistory_RecoveryKeepsWatchThatDidNotAsk: a watch that did not ask
// to be cancelled on recovery (a native watch) lives on across it.
func TestMVCCHistory_RecoveryKeepsWatchThatDidNotAsk(t *testing.T) {
	w, _ := recoverOver(t, "acme/app/k", 0)
	watch.RequestProgress(w)
	select {
	case resp, ok := <-w.Events():
		if !ok {
			t.Fatalf("watch ended with %v, want it alive", w.Err())
		}
		if !resp.Progress {
			t.Fatalf("response = %+v, want progress", resp)
		}
	case <-time.After(committedTestWait):
		t.Fatal("no progress response")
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

	w, err := hub.Watch(context.Background(), "k", etcdSemantics())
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
