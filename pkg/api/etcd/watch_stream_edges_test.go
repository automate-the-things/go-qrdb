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
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/metadata"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// failingRevisionMVCC fails every read of the database's current revision.
func failingRevisionMVCC(err error) *mockMVCCKVServicer {
	return &mockMVCCKVServicer{currentRevisionFn: func(context.Context) (int64, error) { return 0, err }}
}

// TestWithProgressNotifyInterval proves the option reaches the server's
// options, which hand it to every watch stream.
func TestWithProgressNotifyInterval(t *testing.T) {
	s := NewServer("db", ":0", WithProgressNotifyInterval(3*time.Second))
	if got := s.opts.progressNotifyInterval; got != 3*time.Second {
		t.Fatalf("progressNotifyInterval = %v, want 3s", got)
	}
}

// closeFailListener is a listener whose Close fails with a reason other
// than net.ErrClosed.
type closeFailListener struct{ net.Listener }

func (closeFailListener) Close() error { return errors.New("close failed") }

// TestStopLogsListenerCloseFailure proves Stop reports a listener that fails
// to close and still drops it.
func TestStopLogsListenerCloseFailure(t *testing.T) {
	var buf bytes.Buffer
	s := NewServer("db", ":0")
	s.logger = slog.New(slog.NewTextHandler(&buf, nil))
	s.listener = closeFailListener{}
	s.Stop()
	if s.listener != nil {
		t.Fatal("listener kept after Stop")
	}
	if !strings.Contains(buf.String(), "close failed") {
		t.Fatalf("log = %q, want the close failure", buf.String())
	}
}

// TestWatch_ReusedWatchIDEndsTheOldWatch proves a create that reuses a live
// watch's ID ends the old watch.
func TestWatch_ReusedWatchIDEndsTheOldWatch(t *testing.T) {
	first, second := newMockWatcher(1, 0), newMockWatcher(2, 0)
	var opened atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		if opened.Add(1) == 1 {
			return first, nil
		}
		return second, nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(5), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/a", 4, false)
	stream.recvCh <- createReq("/b", 4, false)
	waitFor(t, "both creates answered", func() bool { return len(stream.getSent()) >= 2 })
	first.mu.Lock()
	firstClosed := first.closed
	first.mu.Unlock()
	second.mu.Lock()
	secondClosed := second.closed
	second.mu.Unlock()
	if !firstClosed || secondClosed {
		t.Fatalf("first closed = %v, second closed = %v; want only the replaced watch closed", firstClosed, secondClosed)
	}
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}

// TestWatch_RevisionReadFailsEndsStream proves every answer that carries the
// current revision ends the stream with the read error instead of sending
// revision 0: a cancel, a create the store refused, and a create refused
// before the store.
func TestWatch_RevisionReadFailsEndsStream(t *testing.T) {
	readErr := errors.New("read failed")
	cases := []struct {
		name string
		open func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error)
		reqs []*pb.WatchRequest
	}{
		{
			name: "cancel",
			open: func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
				return &createdAtWatcher{mockWatcher: newMockWatcher(1, 0), created: 7}, nil
			},
			reqs: []*pb.WatchRequest{createReq("/k", 3, false), {RequestUnion: &pb.WatchRequest_CancelRequest{
				CancelRequest: &pb.WatchCancelRequest{WatchId: 3},
			}}},
		},
		{
			name: "store refusal",
			open: func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
				return nil, errors.New("refused")
			},
			reqs: []*pb.WatchRequest{createReq("/k", 3, false)},
		},
		{
			name: "missing key",
			reqs: []*pb.WatchRequest{createReq("", 3, false)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: tc.open}, mvccSvc: failingRevisionMVCC(readErr), clusterID: 1, memberID: 2}
			stream := newMockWatchStream(context.Background())
			for _, r := range tc.reqs {
				stream.recvCh <- r
			}
			close(stream.recvCh)
			if err := srv.Watch(stream); !errors.Is(err, readErr) {
				t.Fatalf("Watch err = %v, want %v", err, readErr)
			}
			for _, resp := range stream.getSent() {
				if resp.Canceled {
					t.Fatalf("sent %+v, want no cancel at revision 0", resp)
				}
			}
		})
	}
}

// TestWatch_EndedWatchFallsBackToItsLastRevision proves a watch that ends
// with an error while the revision cannot be read is cancelled at the last
// revision it reported, never 0.
func TestWatch_EndedWatchFallsBackToItsLastRevision(t *testing.T) {
	w := &createdAtWatcher{mockWatcher: newMockWatcher(1, 0), created: 7}
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return w, nil }
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: failingRevisionMVCC(errors.New("read failed")), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 3, false)
	waitFor(t, "created", func() bool { return len(stream.getSent()) >= 1 })
	w.end(errors.New("overflow"))
	waitFor(t, "cancelled", func() bool { return len(stream.getSent()) >= 2 })
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
	resp := stream.getSent()[1]
	if !resp.Canceled || resp.Header.Revision != 7 {
		t.Fatalf("response = %+v, want a cancel at revision 7", resp)
	}
}

// TestNotifyProgress_DefaultInterval proves a notifier without an interval
// takes etcd's default and stops with its context.
func TestNotifyProgress_DefaultInterval(t *testing.T) {
	srv := &watchServer{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	srv.liveNotifiers.Add(1)
	srv.notifyProgress(ctx, &progressWatcher{mockWatcher: newMockWatcher(1, 0)})
	if n := srv.liveNotifiers.Load(); n != 0 {
		t.Fatalf("liveNotifiers = %d, want 0", n)
	}
}

// TestMonitorLeader_StopsWithStreamContext proves the leader check of a
// require-leader stream stops when the stream's context ends, without
// reporting the leader lost.
func TestMonitorLeader_StopsWithStreamContext(t *testing.T) {
	srv := &watchServer{hasLeader: func(context.Context) bool { return true }, leaderCheckInterval: time.Hour}
	ctx, cancel := context.WithCancel(metadata.NewIncomingContext(context.Background(),
		metadata.Pairs(rpctypes.MetadataRequireLeaderKey, rpctypes.MetadataHasLeader)))
	done := make(chan struct{})
	defer close(done)
	before := runtime.NumGoroutine()
	lost := srv.monitorLeader(ctx, done)
	if lost == nil {
		t.Fatal("monitorLeader returned nil for a require-leader stream")
	}
	cancel()
	waitFor(t, "leader check stopped", func() bool { return runtime.NumGoroutine() < before+1 })
	select {
	case <-lost:
		t.Fatal("leader reported lost when the stream's context ended")
	default:
	}
}
