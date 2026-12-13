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

//go:build qrdb_etcd

package etcd

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// The tests below drive the listener's Watch service with the upstream etcd
// client, so each contract the etcd-watch row states is judged by the client
// that consumes it.

// hubWatchServicer serves watches from h, as a database's watch service does.
func hubWatchServicer(h *watch.Hub) *mockWatchServicer {
	return &mockWatchServicer{watchFn: h.Watch, watchPrefixFn: h.WatchPrefix}
}

// TestEtcdClient_PeriodicProgressNotify: a progress_notify watch that never
// requests progress is sent progress notifications at the current revision.
func TestEtcdClient_PeriodicProgressNotify(t *testing.T) {
	h := watch.NewHub()
	defer h.Close()
	h.MarkNotified(5)
	w := etcdWatcher(t, &watchServer{mvccSvc: revisionMVCC(5), watchSvc: hubWatchServicer(h), clusterID: 1, memberID: 2, progressInterval: 10 * time.Millisecond})
	ch := openWatch(t, w, "k", clientv3.WithProgressNotify())
	for i := 0; i < 2; i++ {
		resp, ok := nextResponse(t, ch)
		if !ok || !resp.IsProgressNotify() || resp.Header.Revision != 5 {
			t.Fatalf("response %d = %+v (open %v), want a progress notification at revision 5", i, resp, ok)
		}
	}
}

// TestEtcdClient_RequireLeaderLost: a require-leader watch whose group loses
// its leader ends with ErrNoLeader.
func TestEtcdClient_RequireLeaderLost(t *testing.T) {
	h := watch.NewHub()
	defer h.Close()
	var has atomic.Bool
	has.Store(true)
	w := etcdWatcher(t, &watchServer{
		mvccSvc: revisionMVCC(5), watchSvc: hubWatchServicer(h), clusterID: 1, memberID: 2,
		hasLeader:           func(context.Context) bool { return has.Load() },
		leaderCheckInterval: time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := w.Watch(clientv3.WithRequireLeader(ctx), "k", clientv3.WithCreatedNotify())
	if resp, ok := nextResponse(t, ch); !ok || !resp.Created {
		t.Fatalf("first response = %+v (open %v), want created", resp, ok)
	}
	has.Store(false)
	for {
		resp, ok := nextResponse(t, ch)
		if !ok {
			t.Fatal("the watch closed without ErrNoLeader")
		}
		if errors.Is(resp.Err(), rpctypes.ErrNoLeader) {
			return
		}
	}
}

// TestEtcdClient_FragmentedRevision: a revision larger than the fragment
// limit reaches a fragment watch in parts that the client joins into one
// response holding all of its events.
func TestEtcdClient_FragmentedRevision(t *testing.T) {
	h := watch.NewHub()
	defer h.Close()
	w := etcdWatcher(t, &watchServer{mvccSvc: revisionMVCC(0), watchSvc: hubWatchServicer(h), clusterID: 1, memberID: 2})
	ch := openWatch(t, w, "p/", clientv3.WithPrefix(), clientv3.WithFragment(), clientv3.WithCreatedNotify())
	if resp, ok := nextResponse(t, ch); !ok || !resp.Created {
		t.Fatalf("first response = %+v (open %v), want created", resp, ok)
	}
	value := bytes.Repeat([]byte("v"), watchFragmentBytes/2)
	const n = 4
	changes := make([]watch.Change, n)
	for i := range changes {
		key := []byte{'p', '/', byte('a' + i)}
		changes[i] = watch.Change{Type: watch.EventPut, Key: key, KV: &kv.KeyValue{Key: key, Value: value, ModRevision: 7}}
	}
	h.Publish(7, changes)
	resp, ok := nextResponse(t, ch)
	if !ok || len(resp.Events) != n || resp.Header.Revision != 7 {
		t.Fatalf("response = %d events at revision %d (open %v); want revision 7's %d events joined", len(resp.Events), resp.Header.Revision, ok, n)
	}
}

// TestEtcdClient_CanceledCarriesCurrentRevision: a watch the server cancels
// reaches the client as Canceled with the database's current revision in its
// header. The client hands on only a Canceled that names a compaction; any
// other closes its channel.
func TestEtcdClient_CanceledCarriesCurrentRevision(t *testing.T) {
	mw := newMockWatcher(1, 0)
	w := etcdWatcher(t, &watchServer{mvccSvc: revisionMVCC(42), watchSvc: servingWatchServicer(mw), clusterID: 1, memberID: 2})
	ch := openWatch(t, w, "k", clientv3.WithCreatedNotify())
	if resp, ok := nextResponse(t, ch); !ok || !resp.Created {
		t.Fatalf("first response = %+v (open %v), want created", resp, ok)
	}
	mw.end(&watch.CompactedError{CompactRevision: 9})
	resp, ok := nextResponse(t, ch)
	if !ok || !resp.Canceled || resp.CompactRevision != 9 || resp.Header.Revision != 42 {
		t.Fatalf("response = %+v (open %v), want Canceled at revision 42", resp, ok)
	}
}
