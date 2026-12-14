//go:build qrdb_etcd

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

package etcd

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// These tests drive the listener with the upstream etcd client, so what they
// check is what an etcd application sees.

// A watch opened with progress_notify gets progress responses on its own,
// one per interval, with no progress request from the client.
func TestEtcdClient_PeriodicProgressNotify(t *testing.T) {
	const storeRev = 42
	hub := watch.NewHub()
	hub.AttachHistory(idleHistory{rev: storeRev}, storeRev)
	srv := &watchServer{
		watchSvc:         service.NewWatchService(hub),
		mvccSvc:          revisionMVCC(storeRev),
		clusterID:        1,
		memberID:         2,
		progressInterval: 10 * time.Millisecond,
	}
	ch := openWatch(t, etcdWatcher(t, srv), "/idle/", clientv3.WithPrefix(), clientv3.WithProgressNotify())
	for i := 0; i < 3; i++ {
		resp, ok := nextResponse(t, ch)
		if !ok || !resp.IsProgressNotify() || resp.Header.Revision < storeRev {
			t.Fatalf("response %d = %+v (open %v), want a progress response at revision >= %d", i, resp, ok, storeRev)
		}
	}
}

// A watch opened with require-leader ends with ErrNoLeader when the leader
// is lost, and its channel closes.
func TestEtcdClient_RequireLeaderLossEndsWatch(t *testing.T) {
	var has atomic.Bool
	has.Store(true)
	mw := newMockWatcher(1, 0)
	srv := &watchServer{
		watchSvc:            servingWatchServicer(mw),
		mvccSvc:             revisionMVCC(9),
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
		t.Fatalf("first response = %+v (open %v), want Created", created, ok)
	}
	has.Store(false)
	var lastErr error
	for {
		resp, ok := nextResponse(t, ch)
		if !ok {
			break
		}
		lastErr = resp.Err()
	}
	if !errors.Is(lastErr, rpctypes.ErrNoLeader) {
		t.Fatalf("last error = %v, want ErrNoLeader", lastErr)
	}
}

// A revision the listener splits into fragments reaches a client that asked
// for fragmentation as one response holding all of its events.
func TestEtcdClient_FragmentedRevisionIsReassembled(t *testing.T) {
	mw := newMockWatcher(1, 4)
	srv := &watchServer{watchSvc: servingWatchServicer(mw), mvccSvc: revisionMVCC(5), clusterID: 1, memberID: 2}
	ch := openWatch(t, etcdWatcher(t, srv), "k", clientv3.WithPrefix(), clientv3.WithFragment(), clientv3.WithCreatedNotify())
	if created, ok := nextResponse(t, ch); !ok || !created.Created {
		t.Fatalf("first response = %+v (open %v), want Created", created, ok)
	}
	mw.events <- putResp(5, "k1", true)
	mw.events <- putResp(5, "k2", true)
	mw.events <- putResp(5, "k3", false)
	resp, ok := nextResponse(t, ch)
	if !ok || len(resp.Events) != 3 || resp.Header.Revision != 5 {
		t.Fatalf("response = %+v (open %v), want revision 5 with 3 events", resp, ok)
	}
}

// A watch the listener ends for a reason is cancelled on the wire with the
// reason and the store's current revision in its header; the etcd client
// takes that Canceled response as the end of the watch and closes its
// channel.
func TestEtcdClient_CanceledCarriesCurrentRevision(t *testing.T) {
	const storeRev = 77
	reason := errors.New("watch consumer overflowed")

	// On the wire.
	recorded := newMockWatcher(1, 0)
	recorded.end(reason)
	raw := newMockWatchStream(context.Background())
	wire := &watchServer{mvccSvc: revisionMVCC(storeRev), clusterID: 1, memberID: 2}
	wire.forwardEvents(raw, 4, recorded, func() {}, func(err error) { t.Errorf("fail(%v)", err) })
	sent := raw.getSent()
	if len(sent) != 1 || !sent[0].Canceled || sent[0].WatchId != 4 ||
		sent[0].Header.GetRevision() != storeRev || sent[0].CancelReason != reason.Error() {
		t.Fatalf("sent = %+v, want one Canceled for watch 4 at revision %d with the reason", sent, storeRev)
	}

	// At the client.
	mw := newMockWatcher(1, 0)
	srv := &watchServer{watchSvc: servingWatchServicer(mw), mvccSvc: revisionMVCC(storeRev), clusterID: 1, memberID: 2}
	ch := openWatch(t, etcdWatcher(t, srv), "k", clientv3.WithCreatedNotify())
	if created, ok := nextResponse(t, ch); !ok || !created.Created {
		t.Fatalf("first response = %+v (open %v), want Created", created, ok)
	}
	mw.end(reason)
	for {
		resp, ok := nextResponse(t, ch)
		if !ok {
			return
		}
		if len(resp.Events) != 0 {
			t.Fatalf("events %+v after the watch ended", resp.Events)
		}
	}
}
