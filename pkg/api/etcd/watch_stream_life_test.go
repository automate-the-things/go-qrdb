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
	"io"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/metadata"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// createdAtWatcher is a watch that reports the revision it registered at.
type createdAtWatcher struct {
	*mockWatcher
	created int64
}

func (w *createdAtWatcher) CreatedRevision() (int64, bool) { return w.created, true }

// revisionMVCC answers rev as the database's current revision.
func revisionMVCC(rev int64) *mockMVCCKVServicer {
	return &mockMVCCKVServicer{currentRevisionFn: func(context.Context) (int64, error) { return rev, nil }}
}

// forward runs srv's forwarder for watch id over w on stream, as the stream's
// request loop starts it, with no ID to release.
func forward(srv *watchServer, stream pb.Watch_WatchServer, id int64, w watch.Watcher, fail func(error)) {
	srv.forwardEvents(&serialWatchStream{Watch_WatchServer: stream}, id, &streamWatch{w: w, stop: func() {}}, func() {}, fail)
}

func createReq(key string, id int64, progress bool) *pb.WatchRequest {
	return &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte(key), WatchId: id, ProgressNotify: progress},
	}}
}

// waitFor polls cond until it holds or 5s pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not reached after 5s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestWatch_CreatedCarriesRegistrationRevision proves the Created response
// carries the revision the watch registered at, not a later read of the
// database's revision.
func TestWatch_CreatedCarriesRegistrationRevision(t *testing.T) {
	w := &createdAtWatcher{mockWatcher: newMockWatcher(1, 0), created: 7}
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return w, nil }
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- createReq("/k", 4, false)
	close(stream.recvCh)
	if err := srv.Watch(stream); !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
	sent := stream.getSent()
	if len(sent) == 0 || !sent[0].Created || sent[0].Header.Revision != 7 {
		t.Fatalf("sent = %+v, want Created at the registration revision 7", sent)
	}
}

// TestWatch_RefusedCreateCarriesRevision proves a create refused before or
// by the watch store answers with the current revision in its header.
func TestWatch_RefusedCreateCarriesRevision(t *testing.T) {
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return nil, errors.New("refused")
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(42), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- createReq("", 1, false)
	stream.recvCh <- createReq("/k", 2, false)
	close(stream.recvCh)
	_ = srv.Watch(stream)
	sent := stream.getSent()
	if len(sent) != 2 {
		t.Fatalf("sent %d responses, want 2: %+v", len(sent), sent)
	}
	for i, resp := range sent {
		if !resp.Canceled || resp.Header.Revision != 42 {
			t.Fatalf("response %d = %+v, want a refusal at revision 42", i, resp)
		}
	}
}

// TestWatch_RequireLeaderLostEndsStream proves a require-leader stream that
// loses its leader after it was opened ends with ErrGRPCNoLeader.
func TestWatch_RequireLeaderLostEndsStream(t *testing.T) {
	var has atomic.Bool
	has.Store(true)
	srv := &watchServer{
		clusterID:           1,
		memberID:            2,
		hasLeader:           func(context.Context) bool { return has.Load() },
		leaderCheckInterval: time.Millisecond,
	}
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs(rpctypes.MetadataRequireLeaderKey, rpctypes.MetadataHasLeader))
	stream := newMockWatchStream(ctx)
	t.Cleanup(func() { close(stream.recvCh) })
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	select {
	case err := <-done:
		t.Fatalf("Watch ended with a leader present: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	has.Store(false)
	select {
	case err := <-done:
		if !errors.Is(err, rpctypes.ErrGRPCNoLeader) {
			t.Fatalf("Watch err = %v, want ErrGRPCNoLeader", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Watch did not end after the leader was lost")
	}
}

// flippingLeaderMVCC is an MVCC service whose Raft group reports a leader
// until the test takes it away.
type flippingLeaderMVCC struct {
	*mockMVCCKVServicer
	has atomic.Bool
}

func (m *flippingLeaderMVCC) HasLeader() bool { return m.has.Load() }

// TestWatch_RequireLeaderGroupLosesLeaderWithLiveWatch proves, through the
// listener's own leader check of the MVCC service, that a require-leader
// stream serving a live watch ends with etcd's no-leader error once the
// group reports no leader, as etcd ends it, and the watch is closed.
func TestWatch_RequireLeaderGroupLosesLeaderWithLiveWatch(t *testing.T) {
	mvcc := &flippingLeaderMVCC{mockMVCCKVServicer: revisionMVCC(5)}
	mvcc.has.Store(true)
	w := newMockWatcher(1, 0)
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return w, nil }
	srv := &watchServer{
		watchSvc:            &mockWatchServicer{watchFn: open},
		mvccSvc:             mvcc,
		clusterID:           1,
		memberID:            2,
		hasLeader:           mvccLeaderCheck(mvcc),
		leaderCheckInterval: time.Millisecond,
	}
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs(rpctypes.MetadataRequireLeaderKey, rpctypes.MetadataHasLeader))
	stream := newMockWatchStream(ctx)
	t.Cleanup(func() { close(stream.recvCh) })
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 3, false)
	waitFor(t, "created", func() bool { return len(stream.getSent()) >= 1 })
	if resp := stream.getSent()[0]; !resp.Created || resp.Canceled {
		t.Fatalf("create = %+v, want the watch created while the group has a leader", resp)
	}
	mvcc.has.Store(false)
	select {
	case err := <-done:
		if got, want := rpctypes.ErrorDesc(err), rpctypes.ErrNoLeader.Error(); got != want {
			t.Fatalf("Watch err = %v, want etcd's %q", err, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Watch did not end after the group lost its leader")
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if !closed {
		t.Fatal("live watch left open after the stream ended")
	}
}

// TestWatch_ProgressNotifierStopsOnCancel proves a cancel request stops the
// watch's progress notifier while the stream lives on.
func TestWatch_ProgressNotifierStopsOnCancel(t *testing.T) {
	w := &progressWatcher{mockWatcher: newMockWatcher(1, 0)}
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return w, nil }
	srv := &watchServer{mvccSvc: revisionMVCC(0), watchSvc: &mockWatchServicer{watchFn: open}, clusterID: 1, memberID: 2, progressInterval: time.Millisecond}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 3, true)
	waitFor(t, "notifier running", func() bool { return w.requests.Load() > 0 })
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 3},
	}}
	waitFor(t, "notifier stopped after cancel", func() bool { return srv.liveNotifiers.Load() == 0 })

	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}

// TestWatch_ProgressNotifierStopsWhenWatchEnds proves a watch that ends on
// its own -- forwardEvents returning -- takes its progress notifier with it.
func TestWatch_ProgressNotifierStopsWhenWatchEnds(t *testing.T) {
	w := &progressWatcher{mockWatcher: newMockWatcher(1, 0)}
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return w, nil }
	srv := &watchServer{mvccSvc: revisionMVCC(0), watchSvc: &mockWatchServicer{watchFn: open}, clusterID: 1, memberID: 2, progressInterval: time.Millisecond}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 3, true)
	waitFor(t, "notifier running", func() bool { return w.requests.Load() > 0 })
	w.end(errors.New("overflow"))
	waitFor(t, "notifier stopped after the watch ended", func() bool { return srv.liveNotifiers.Load() == 0 })

	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}
