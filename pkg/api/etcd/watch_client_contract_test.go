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

// The tests here hold the listener to its watch contract as the upstream
// etcd client sees it: a real gRPC server serving watchServer over a real
// hub, read through clientv3. They set the listener's intervals, which the
// server binary does not expose, so they live beside the listener rather
// than in test/integration.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// fragmentCountingServer serves srv's Watch, counting the fragment
// responses it sends on the wire.
type fragmentCountingServer struct {
	pb.UnimplementedWatchServer
	srv       *watchServer
	fragments atomic.Int32
}

type fragmentCountingStream struct {
	pb.Watch_WatchServer
	fragments *atomic.Int32
}

func (s *fragmentCountingStream) Send(resp *pb.WatchResponse) error {
	if resp.Fragment {
		s.fragments.Add(1)
	}
	return s.Watch_WatchServer.Send(resp)
}

func (f *fragmentCountingServer) Watch(stream pb.Watch_WatchServer) error {
	return f.srv.Watch(&fragmentCountingStream{Watch_WatchServer: stream, fragments: &f.fragments})
}

// clientOver serves ws on an in-memory gRPC listener and returns an
// upstream etcd watch client of it.
func clientOver(t *testing.T, ws pb.WatchServer) clientv3.Watcher {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	pb.RegisterWatchServer(gs, ws)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	w := clientv3.NewWatchFromWatchClient(pb.NewWatchClient(conn), clientv3.NewCtxClient(context.Background()))
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// hubServer is a watch server over a fresh hub.
func hubServer(t *testing.T, rev int64) (*watch.Hub, *watchServer) {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	svc := &mockWatchServicer{watchFn: hub.Watch, watchPrefixFn: hub.WatchPrefix}
	return hub, &watchServer{watchSvc: svc, mvccSvc: revisionMVCC(rev), clusterID: 1, memberID: 2}
}

func mustCreated(t *testing.T, ch clientv3.WatchChan) clientv3.WatchResponse {
	t.Helper()
	resp, ok := nextResponse(t, ch)
	if !ok || !resp.Created {
		t.Fatalf("first response = %+v (open %v), want the created notification", resp, ok)
	}
	return resp
}

// TestEtcdClient_ProgressNotifyIsPeriodic: a watch opened with
// progress_notify gets progress notifications on its own, with no
// RequestProgress, at the revision its events reached.
func TestEtcdClient_ProgressNotifyIsPeriodic(t *testing.T) {
	hub, srv := hubServer(t, 7)
	srv.progressInterval = 20 * time.Millisecond
	ch := openWatch(t, clientOver(t, srv), "k", clientv3.WithProgressNotify(), clientv3.WithCreatedNotify())
	mustCreated(t, ch)
	hub.NotifyPut([]byte("k"), &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), CreateRevision: 7, ModRevision: 7}, nil)

	sawEvent := false
	for {
		resp, ok := nextResponse(t, ch)
		if !ok {
			t.Fatal("watch closed before a progress notification")
		}
		if len(resp.Events) > 0 {
			sawEvent = true
			continue
		}
		if !resp.IsProgressNotify() {
			continue
		}
		if !sawEvent {
			// A notification may arrive before the put; wait for one after.
			continue
		}
		if resp.Header.Revision != 7 {
			t.Fatalf("progress notification at revision %d, want 7", resp.Header.Revision)
		}
		return
	}
}

// TestEtcdClient_RequireLeaderEndsOnLeaderLoss: a require-leader watch
// that was served while the group had a leader ends with ErrNoLeader once
// the leader is lost.
func TestEtcdClient_RequireLeaderEndsOnLeaderLoss(t *testing.T) {
	_, srv := hubServer(t, 1)
	var leader atomic.Bool
	leader.Store(true)
	srv.hasLeader = func(context.Context) bool { return leader.Load() }
	srv.leaderCheckInterval = 10 * time.Millisecond
	w := clientOver(t, srv)

	ctx, cancel := context.WithCancel(clientv3.WithRequireLeader(context.Background()))
	t.Cleanup(cancel)
	ch := w.Watch(ctx, "k", clientv3.WithCreatedNotify())
	mustCreated(t, ch)
	leader.Store(false)

	deadline := time.After(5 * time.Second)
	for {
		select {
		case resp, ok := <-ch:
			if !ok {
				t.Fatal("watch closed without reporting the lost leader")
			}
			if err := resp.Err(); err != nil {
				if !errors.Is(err, rpctypes.ErrNoLeader) {
					t.Fatalf("watch ended with %v, want %v", err, rpctypes.ErrNoLeader)
				}
				return
			}
		case <-deadline:
			t.Fatal("watch still open 5s after the leader was lost")
		}
	}
}

// TestEtcdClient_FragmentedRevisionArrivesWhole: a revision over the
// fragment limit crosses the wire as fragments to a watch that asked for
// them, and the client receives it as one response of every event.
func TestEtcdClient_FragmentedRevisionArrivesWhole(t *testing.T) {
	hub, srv := hubServer(t, 9)
	counting := &fragmentCountingServer{srv: srv}
	ch := openWatch(t, clientOver(t, counting), "big/", clientv3.WithPrefix(), clientv3.WithFragment(), clientv3.WithCreatedNotify())
	mustCreated(t, ch)

	const n = 3
	value := bytes.Repeat([]byte("v"), watchFragmentBytes/2)
	changes := make([]watch.Change, n)
	for i := range changes {
		key := []byte(fmt.Sprintf("big/%d", i))
		changes[i] = watch.Change{Type: watch.EventPut, Key: key, KV: &kv.KeyValue{Key: key, Value: value, CreateRevision: 9, ModRevision: 9}}
	}
	hub.Publish(9, changes)

	resp, ok := nextResponse(t, ch)
	if !ok {
		t.Fatal("watch closed before the revision arrived")
	}
	if len(resp.Events) != n {
		t.Fatalf("received %d events in one response, want all %d of the revision", len(resp.Events), n)
	}
	for _, ev := range resp.Events {
		if ev.Kv.ModRevision != 9 {
			t.Fatalf("event at revision %d, want 9", ev.Kv.ModRevision)
		}
	}
	if got := counting.fragments.Load(); got == 0 {
		t.Fatal("the revision crossed the wire whole, want it fragmented")
	}
}

// TestEtcdClient_CanceledCarriesCurrentRevision: a watch the server ends
// reaches the client as Canceled with the current revision in its header.
// The upstream client hands its caller only a compaction's Canceled (it
// closes the channel on any other), so the watch ends by compaction.
func TestEtcdClient_CanceledCarriesCurrentRevision(t *testing.T) {
	mw := newMockWatcher(1, 0)
	w := clientOver(t, &watchServer{watchSvc: servingWatchServicer(mw), mvccSvc: revisionMVCC(42), clusterID: 1, memberID: 2})
	ch := openWatch(t, w, "k", clientv3.WithCreatedNotify())
	mustCreated(t, ch)
	mw.end(&watch.CompactedError{CompactRevision: 9})

	resp, ok := nextResponse(t, ch)
	if !ok || !resp.Canceled || resp.CompactRevision != 9 {
		t.Fatalf("response = %+v (open %v), want Canceled at CompactRevision 9", resp, ok)
	}
	if resp.Header.Revision != 42 {
		t.Fatalf("Canceled header revision = %d, want the current revision 42", resp.Header.Revision)
	}
}
