//go:build qrdb_etcd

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

package etcd

// The upstream etcd client (go.etcd.io/etcd/client/v3) driving the listener's
// Watch RPC over gRPC: the client's own progress, require-leader, fragment
// and cancel handling is what these tests hold the listener to.

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// progressMockWatcher answers RequestProgress the way the hub does: a
// progress response at rev on the watch's channel.
type progressMockWatcher struct {
	*mockWatcher
	rev       int64
	requested atomic.Int64
}

func (w *progressMockWatcher) RequestProgress() {
	w.requested.Add(1)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	select {
	case w.events <- watch.WatchResponse{Revision: w.rev, Progress: true}:
	default:
	}
}

// sequencedWatchServicer serves the n-th watch opened with ws[n].
func sequencedWatchServicer(ws ...watch.Watcher) *mockWatchServicer {
	var (
		mu sync.Mutex
		n  int
	)
	serve := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		mu.Lock()
		defer mu.Unlock()
		if n >= len(ws) {
			return nil, errors.New("no watcher left")
		}
		w := ws[n]
		n++
		return w, nil
	}
	return &mockWatchServicer{watchFn: serve, watchPrefixFn: serve}
}

// putEvent is a put of key at rev.
func putEvent(key string, rev int64) *watch.Event {
	return &watch.Event{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev}}
}

// TestEtcdClient_PeriodicProgressNotify: a watch created with progress_notify
// receives progress notifications the client never asked for, at the
// revision the watch vouches for.
func TestEtcdClient_PeriodicProgressNotify(t *testing.T) {
	mw := &progressMockWatcher{mockWatcher: newMockWatcher(1, 4), rev: 11}
	srv := &watchServer{watchSvc: servingWatchServicer(mw), mvccSvc: revisionMVCC(11), clusterID: 1, memberID: 2, progressInterval: 10 * time.Millisecond}
	ch := openWatch(t, etcdWatcher(t, srv), "k", clientv3.WithProgressNotify())
	for {
		resp, ok := nextResponse(t, ch)
		if !ok {
			t.Fatal("the watch channel closed before a progress notification")
		}
		if resp.Created {
			continue
		}
		if !resp.IsProgressNotify() || resp.Header.Revision != 11 {
			t.Fatalf("response = %+v, want a progress notification at revision 11", resp)
		}
		break
	}
	if mw.requested.Load() == 0 {
		t.Fatal("the listener never asked the watch for progress")
	}
}

// TestEtcdClient_RequireLeaderLeaderLoss: a require-leader watch whose group
// loses its leader after the watch was created ends on the client with
// etcd's no-leader error, and its channel closes.
func TestEtcdClient_RequireLeaderLeaderLoss(t *testing.T) {
	var has atomic.Bool
	has.Store(true)
	mw := newMockWatcher(1, 4)
	srv := &watchServer{
		watchSvc:            servingWatchServicer(mw),
		mvccSvc:             revisionMVCC(5),
		clusterID:           1,
		memberID:            2,
		hasLeader:           func(context.Context) bool { return has.Load() },
		leaderCheckInterval: time.Millisecond,
	}
	w := etcdWatcher(t, srv)
	ctx, cancel := context.WithCancel(clientv3.WithRequireLeader(context.Background()))
	t.Cleanup(cancel)
	ch := w.Watch(ctx, "k", clientv3.WithCreatedNotify())
	if created, ok := nextResponse(t, ch); !ok || !created.Created {
		t.Fatalf("first response = %+v (open %v), want the created notification", created, ok)
	}

	has.Store(false)
	var lastErr error
	for {
		resp, ok := nextResponse(t, ch)
		if !ok {
			break
		}
		if err := resp.Err(); err != nil {
			lastErr = err
		}
	}
	if !errors.Is(lastErr, rpctypes.ErrNoLeader) {
		t.Fatalf("the watch ended with %v, want etcd's no-leader error", lastErr)
	}
}

// TestEtcdClient_FragmentsReassembleBesideAnotherWatch: two watches share one
// client stream; one revision of the first arrives in fragments while the
// second has an event of its own. The client reassembles the first's
// revision into one response and still receives the second's event: no
// response of the second watch lands between the first's fragments, where
// the client would drop it.
func TestEtcdClient_FragmentsReassembleBesideAnotherWatch(t *testing.T) {
	// a is unbuffered: a send completes when a's forwarder takes the response.
	a, b := newMockWatcher(1, 0), newMockWatcher(2, 4)
	srv := &watchServer{watchSvc: sequencedWatchServicer(a, b), mvccSvc: revisionMVCC(6), clusterID: 1, memberID: 2}
	w := etcdWatcher(t, srv)
	chA := openWatch(t, w, "a", clientv3.WithFragment(), clientv3.WithCreatedNotify())
	if created, ok := nextResponse(t, chA); !ok || !created.Created {
		t.Fatalf("watch a: first response = %+v, want the created notification", created)
	}
	chB := openWatch(t, w, "b", clientv3.WithCreatedNotify())
	if created, ok := nextResponse(t, chB); !ok || !created.Created {
		t.Fatalf("watch b: first response = %+v, want the created notification", created)
	}

	sendA := func(what string, resp watch.WatchResponse) {
		t.Helper()
		select {
		case a.events <- resp:
		case <-time.After(5 * time.Second):
			t.Fatalf("a's forwarder did not take %s within 5s", what)
		}
	}
	sendA("the first fragment", watch.WatchResponse{Revision: 5, Events: []*watch.Event{putEvent("a1", 5)}, Fragment: true})
	// The forwarder ignores a Created response, and takes this one only after
	// it is done with the fragment: whatever it does with the fragment has
	// happened before b's event is sent.
	sendA("the response after it", watch.WatchResponse{Created: true})
	b.events <- watch.WatchResponse{Revision: 6, Events: []*watch.Event{putEvent("b", 6)}}
	// b's event reaches the client while a's revision is still incomplete.
	respB, ok := nextResponse(t, chB)
	if !ok || len(respB.Events) != 1 || string(respB.Events[0].Kv.Key) != "b" {
		t.Fatalf("watch b: response = %+v (open %v), want its event b", respB, ok)
	}
	sendA("the last fragment", watch.WatchResponse{Revision: 5, Events: []*watch.Event{putEvent("a2", 5)}})

	respA, ok := nextResponse(t, chA)
	if !ok || len(respA.Events) != 2 || string(respA.Events[0].Kv.Key) != "a1" || string(respA.Events[1].Kv.Key) != "a2" {
		t.Fatalf("watch a: response = %+v (open %v), want revision 5 reassembled as a1, a2", respA, ok)
	}
}

// TestEtcdClient_CanceledCarriesCurrentRevision: a watch the hub ends -- here
// overtaken by compaction -- reaches the client as a Canceled response whose
// header is the database's current revision, not 0.
func TestEtcdClient_CanceledCarriesCurrentRevision(t *testing.T) {
	mw := newMockWatcher(1, 0)
	w := etcdWatcher(t, &watchServer{watchSvc: servingWatchServicer(mw), mvccSvc: revisionMVCC(42), clusterID: 1, memberID: 2})
	ch := openWatch(t, w, "k", clientv3.WithRev(3), clientv3.WithCreatedNotify())
	created, ok := nextResponse(t, ch)
	if !ok || !created.Created || created.Header.Revision == 0 {
		t.Fatalf("first response = %+v, want the created notification at a revision", created)
	}
	mw.end(&watch.CompactedError{CompactRevision: 9})

	resp, ok := nextResponse(t, ch)
	if !ok || !resp.Canceled || resp.Header.Revision != 42 {
		t.Fatalf("response = %+v (open %v), want Canceled at the current revision 42", resp, ok)
	}
}
