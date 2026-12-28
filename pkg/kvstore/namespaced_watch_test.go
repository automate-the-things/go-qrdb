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

package kvstore

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// watchTestDeadline bounds every wait for a delivery in this file.
const watchTestDeadline = 10 * time.Second

// hubStore is a memory store whose watch is a hub the test publishes to.
type hubStore struct {
	*MemoryKVStore
	hub *watch.Hub
}

func newHubStore(t *testing.T) *hubStore {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	return &hubStore{MemoryKVStore: NewMemoryKVStore(), hub: hub}
}

func (s *hubStore) WatchPrefix(ctx context.Context, prefix string, startRevision int64) (watch.Watcher, error) {
	return s.hub.WatchPrefix(ctx, prefix, watch.WithStartRevision(startRevision), watch.WithPrevKV())
}

// put publishes a committed put of key at rev.
func (s *hubStore) put(key string, rev int64) {
	s.hub.NotifyPut([]byte(key), &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev},
		&kv.KeyValue{Key: []byte(key), Value: []byte("old"), ModRevision: rev - 1})
}

// watched opens a watch on a namespaced view of s.
func watched(t *testing.T, ctx context.Context, s KVStore, ns, prefix string) watch.Watcher {
	t.Helper()
	store, err := NewNamespacedKVStore(s, ns)
	require.NoError(t, err)
	watchable, ok := store.(WatchableKVStore)
	require.True(t, ok, "a namespaced view of a watchable store must be watchable")
	w, err := watchable.WatchPrefix(ctx, prefix, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// next returns the watch's next response, or fails the test.
func next(t *testing.T, w watch.Watcher) watch.WatchResponse {
	t.Helper()
	select {
	case resp, ok := <-w.Events():
		require.True(t, ok, "the watch ended: %v", w.Err())
		return resp
	case <-time.After(watchTestDeadline):
		require.FailNow(t, "no response arrived")
		return watch.WatchResponse{}
	}
}

// ended waits for the watch's channel to close.
func ended(t *testing.T, w watch.Watcher) {
	t.Helper()
	deadline := time.After(watchTestDeadline)
	for {
		select {
		case _, ok := <-w.Events():
			if !ok {
				return
			}
		case <-deadline:
			require.FailNow(t, "the watch did not end")
		}
	}
}

func TestNamespacedWatch_SeesItsOwnPrefixStrippedAndNoOtherNamespace(t *testing.T) {
	s := newHubStore(t)
	acme := watched(t, t.Context(), s, "acme/", "user/")

	s.put("other/user/1", 1)
	s.put("acme/role/1", 2)
	s.put("acme/user/1", 3)

	resp := next(t, acme)
	require.Len(t, resp.Events, 1)
	require.Equal(t, "user/1", string(resp.Events[0].Kv.Key))
	require.Equal(t, "user/1", string(resp.Events[0].PrevKv.Key))
	require.Equal(t, int64(3), resp.Events[0].Kv.ModRevision)
}

func TestNamespacedWatch_AnEmptyPrefixStaysInsideTheNamespace(t *testing.T) {
	s := newHubStore(t)
	acme := watched(t, t.Context(), s, "acme/", "")

	s.put("acmeco/user/1", 1)
	s.put("acme/user/1", 2)

	require.Equal(t, "user/1", string(next(t, acme).Events[0].Kv.Key))
}

// Every watcher of a change is handed the same event, so stripping the
// namespace from one must not show in another.
func TestNamespacedWatch_StrippingLeavesTheSharedEventAlone(t *testing.T) {
	s := newHubStore(t)
	raw, err := s.WatchPrefix(t.Context(), "acme/", 0)
	require.NoError(t, err)
	acme := watched(t, t.Context(), s, "acme/", "")

	s.put("acme/user/1", 1)

	require.Equal(t, "user/1", string(next(t, acme).Events[0].Kv.Key))
	require.Equal(t, "acme/user/1", string(next(t, raw).Events[0].Kv.Key))
}

func TestNamespacedWatch_StripKeepsWhatIsAbsent(t *testing.T) {
	w := &namespacedWatcher{prefix: "acme/"}
	require.Nil(t, w.strip(nil))
	got := w.strip([]*watch.Event{nil, {Type: watch.EventDelete}})
	require.Len(t, got, 2)
	require.Nil(t, got[0])
	require.Equal(t, watch.EventDelete, got[1].Type)
	require.Nil(t, got[1].Kv)
}

// The write capabilities, one type each, so a test store carries exactly the
// ones its case names. They sit a level below the KVStore a case embeds, so
// they add only the methods that one lacks.
type (
	atomicOps  struct{ AtomicKVStore }
	guardedOps struct{}
	multiOps   struct{ guardedOps }
)

func (guardedOps) PutAllIfUnchanged(context.Context, string, []byte, []KV) (bool, error) {
	return true, nil
}

func (multiOps) PutAllIfAllUnchanged(context.Context, []Guard, []KV) (bool, error) {
	return true, nil
}

// The cases are every combination of write capabilities NewNamespacedKVStore
// tells apart, each over an inner store that can be watched and one that
// cannot.
func TestNamespacedWatch_IsWatchableExactlyWhenTheInnerStoreIs(t *testing.T) {
	hub := newHubStore(t)
	mem := hub.MemoryKVStore
	type watching = *namespaceWatch
	w := &namespaceWatch{watchInner: hub}

	for _, tc := range []struct {
		name                              string
		inner                             KVStore
		atomic, guarded, multi, watchable bool
	}{
		{"plain", struct{ KVStore }{mem}, false, false, false, false},
		{"atomic", mem, true, false, false, false},
		{"guarded", struct {
			KVStore
			guardedOps
		}{KVStore: mem}, false, true, false, false},
		{"guarded atomic", struct {
			KVStore
			atomicOps
			guardedOps
		}{KVStore: mem, atomicOps: atomicOps{mem}}, true, true, false, false},
		{"multi", struct {
			KVStore
			multiOps
		}{KVStore: mem}, false, true, true, false},
		{"multi atomic", struct {
			KVStore
			atomicOps
			multiOps
		}{KVStore: mem, atomicOps: atomicOps{mem}}, true, true, true, false},
		{"watchable plain", struct {
			KVStore
			watching
		}{mem, w}, false, false, false, true},
		{"watchable atomic", hub, true, false, false, true},
		{"watchable guarded", struct {
			KVStore
			guardedOps
			watching
		}{KVStore: mem, watching: w}, false, true, false, true},
		{"watchable guarded atomic", struct {
			KVStore
			atomicOps
			guardedOps
			watching
		}{KVStore: mem, atomicOps: atomicOps{mem}, watching: w}, true, true, false, true},
		{"watchable multi", struct {
			KVStore
			multiOps
			watching
		}{KVStore: mem, watching: w}, false, true, true, true},
		{"watchable multi atomic", struct {
			KVStore
			atomicOps
			multiOps
			watching
		}{KVStore: mem, atomicOps: atomicOps{mem}, watching: w}, true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := NewNamespacedKVStore(tc.inner, "acme/")
			require.NoError(t, err)
			_, isAtomic := store.(AtomicKVStore)
			_, isGuarded := store.(GuardedBatchKVStore)
			_, isMulti := store.(MultiGuardedBatchKVStore)
			_, isWatchable := store.(WatchableKVStore)
			require.Equal(t, tc.atomic, isAtomic, "AtomicKVStore")
			require.Equal(t, tc.guarded, isGuarded, "GuardedBatchKVStore")
			require.Equal(t, tc.multi, isMulti, "MultiGuardedBatchKVStore")
			require.Equal(t, tc.watchable, isWatchable, "WatchableKVStore")

			// The wrapper still confines the plain operations.
			require.NoError(t, store.Put(t.Context(), "k", []byte(tc.name)))
			got, err := mem.Get(t.Context(), "acme/k")
			require.NoError(t, err)
			require.Equal(t, tc.name, string(got))
		})
	}

	// A store of another type is given no capability it was not built with.
	require.Same(t, mem, watchableNamespaced(mem, hub, "acme/"))
}

func TestNamespacedWatch_OpenErrorIsReturned(t *testing.T) {
	s := newHubStore(t)
	store, err := NewNamespacedKVStore(s, "acme/")
	require.NoError(t, err)

	// The hub has no history attached, so it cannot serve a revision.
	_, err = store.(WatchableKVStore).WatchPrefix(t.Context(), "", 1)
	require.ErrorIs(t, err, watch.ErrStartRevisionUnsupported)
}

func TestNamespacedWatch_EndTheConsumerAskedForHasNoError(t *testing.T) {
	s := newHubStore(t)

	closed := watched(t, t.Context(), s, "acme/", "")
	require.NoError(t, closed.Close())
	ended(t, closed)
	require.NoError(t, closed.Err())
	require.NoError(t, closed.Close(), "Close is idempotent")

	ctx, cancel := context.WithCancel(t.Context())
	cancelled := watched(t, ctx, s, "acme/", "")
	cancel()
	ended(t, cancelled)
	require.NoError(t, cancelled.Err())
}

func TestNamespacedWatch_AStreamClosedBeneathItIsReported(t *testing.T) {
	s := newHubStore(t)
	w := watched(t, t.Context(), s, "acme/", "")
	require.NoError(t, w.Err(), "an open watch has no error")

	s.hub.Close()
	ended(t, w)
	var closed *watch.HubClosedError
	require.ErrorAs(t, w.Err(), &closed)
}

// failingWatcher is an inner watch that ends with a reason of its own.
type failingWatcher struct {
	events chan watch.WatchResponse
	err    error
}

func (f *failingWatcher) Events() <-chan watch.WatchResponse { return f.events }
func (f *failingWatcher) WatchID() int64                     { return 42 }
func (f *failingWatcher) Close() error                       { return nil }
func (f *failingWatcher) Err() error                         { return f.err }

func TestNamespacedWatch_TheInnerWatchsReasonIsForwarded(t *testing.T) {
	reason := errors.New("reason")
	inner := &failingWatcher{events: make(chan watch.WatchResponse), err: reason}
	w := newNamespacedWatcher(t.Context(), inner, "acme/")
	close(inner.events)
	ended(t, w)
	require.ErrorIs(t, w.Err(), reason)
	require.Equal(t, int64(42), w.WatchID())
	require.False(t, w.AnswersProgress())
	w.RequestProgress()
	_, known := w.CreatedRevision()
	require.False(t, known)
}

func TestNamespacedWatch_ForwardsProgressAndCreatedRevision(t *testing.T) {
	s := newHubStore(t)
	s.hub.MarkNotified(7)
	w := watched(t, t.Context(), s, "acme/", "")
	require.True(t, watch.AnswersProgress(w))
	rev, known := watch.CreatedRevision(w)
	require.True(t, known)
	require.Equal(t, int64(7), rev)
	watch.RequestProgress(w)
	require.Equal(t, int64(7), next(t, w).Revision)
}

// A consumer that leaves with deliveries pending receives none of them, so
// the forwarding goroutine is parked on a send when the watch is abandoned:
// closing the watch, like cancelling its context, must release it.
func TestNamespacedWatch_AnAbandonedWatchLeavesNoGoroutine(t *testing.T) {
	s := newHubStore(t)
	store, err := NewNamespacedKVStore(s, "acme/")
	require.NoError(t, err)
	watchable := store.(WatchableKVStore)

	const rounds = 50
	before := runtime.NumGoroutine()
	for i := range rounds {
		ctx, cancel := context.WithCancel(t.Context())
		w, err := watchable.WatchPrefix(ctx, "", 0)
		require.NoError(t, err)
		s.put("acme/k", int64(2*i+1))
		s.put("acme/k", int64(2*i+2))
		if i%2 == 0 {
			require.NoError(t, w.Close())
			t.Cleanup(cancel)
		} else {
			cancel()
		}
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() < before+rounds/2 },
		watchTestDeadline, 10*time.Millisecond, "abandoned watches left goroutines behind")
}
