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

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// failingRevisionMVCC fails every read of the database's current revision.
func failingRevisionMVCC(err error) *mockMVCCKVServicer {
	return &mockMVCCKVServicer{currentRevisionFn: func(context.Context) (int64, error) { return 0, err }}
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

// TestWatch_DuplicateWatchIDIsRefused proves a create that names a live
// watch's ID is refused as etcd refuses it, before a watch is opened, and the
// live watch keeps its subscription.
func TestWatch_DuplicateWatchIDIsRefused(t *testing.T) {
	first := newMockWatcher(1, 1)
	var opened atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		opened.Add(1)
		return first, nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(5), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/a", 4, false)
	stream.recvCh <- createReq("/b", 4, false)
	waitFor(t, "both creates answered", func() bool { return len(stream.getSent()) >= 2 })
	refused := stream.getSent()[1]
	if !refused.Created || !refused.Canceled || refused.WatchId != invalidWatchID || refused.CancelReason != errDuplicateWatchID {
		t.Fatalf("second create = %+v, want a failed create with %q", refused, errDuplicateWatchID)
	}
	if n := opened.Load(); n != 1 {
		t.Fatalf("watches opened = %d, want 1: a refused create opens none", n)
	}

	first.events <- watch.WatchResponse{Revision: 6, Events: []*watch.Event{{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("/a"), ModRevision: 6}}}}
	waitFor(t, "the live watch's event", func() bool { return len(stream.getSent()) >= 3 })
	if resp := stream.getSent()[2]; resp.WatchId != 4 || len(resp.Events) != 1 || resp.Canceled {
		t.Fatalf("event response = %+v, want watch 4's event", resp)
	}
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}

// TestWatch_AutomaticIDSkipsExplicitIDs proves an automatic watch ID is one
// no live watch of the stream holds, though explicit IDs do not advance the
// counter, so a create without an ID never ends a watch that named one.
func TestWatch_AutomaticIDSkipsExplicitIDs(t *testing.T) {
	ws := []*mockWatcher{newMockWatcher(1, 0), newMockWatcher(2, 0), newMockWatcher(3, 0)}
	var opened atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return ws[opened.Add(1)-1], nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(5), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/a", 1, false)
	stream.recvCh <- createReq("/b", 0, false)
	stream.recvCh <- createReq("/c", 0, false)
	waitFor(t, "three creates answered", func() bool { return len(stream.getSent()) >= 3 })
	for i, want := range []int64{1, 2, 3} {
		if resp := stream.getSent()[i]; !resp.Created || resp.Canceled || resp.WatchId != want {
			t.Fatalf("create %d = %+v, want watch %d created", i, resp, want)
		}
	}
	for i, w := range ws {
		w.mu.Lock()
		closed := w.closed
		w.mu.Unlock()
		if closed {
			t.Fatalf("watch %d closed by a later create", i+1)
		}
	}
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}

// TestWatch_EndedWatchFreesItsID proves a watch the server cancels frees its
// ID before the client reads the Canceled response, so the client can watch
// again under the same ID.
func TestWatch_EndedWatchFreesItsID(t *testing.T) {
	ws := []*mockWatcher{newMockWatcher(1, 0), newMockWatcher(2, 0)}
	var opened atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return ws[opened.Add(1)-1], nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(5), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/a", 4, false)
	waitFor(t, "created", func() bool { return len(stream.getSent()) >= 1 })
	ws[0].end(errors.New("overflow"))
	waitFor(t, "cancelled", func() bool { return len(stream.getSent()) >= 2 })
	stream.recvCh <- createReq("/a", 4, false)
	waitFor(t, "created again", func() bool { return len(stream.getSent()) >= 3 })
	if resp := stream.getSent()[2]; !resp.Created || resp.Canceled || resp.WatchId != 4 {
		t.Fatalf("second create = %+v, want watch 4 created", resp)
	}
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}

// silentStreamWatcher is a watch that cannot answer a progress request: the
// listener sees only the watch.Watcher methods of the mock it hides.
type silentStreamWatcher struct{ watch.Watcher }

// TestWatch_RefusesWatchThatCannotAnswerProgress proves a create whose watch
// cannot answer a progress request is refused with a failed create, and the
// watch is closed, instead of leaving a later ProgressRequest unanswered.
func TestWatch_RefusesWatchThatCannotAnswerProgress(t *testing.T) {
	inner := newMockWatcher(1, 0)
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return silentStreamWatcher{inner}, nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(5), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- createReq("/a", 4, false)
	close(stream.recvCh)
	if err := srv.Watch(stream); !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
	sent := stream.getSent()
	if len(sent) != 1 || !sent[0].Created || !sent[0].Canceled || sent[0].CancelReason != errNoProgress {
		t.Fatalf("sent %+v, want one failed create with %q", sent, errNoProgress)
	}
	inner.mu.Lock()
	closed := inner.closed
	inner.mu.Unlock()
	if !closed {
		t.Fatal("refused watch left open")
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
		// open keeps the stream open: the watch's forwarder answers a
		// cancel, after the request loop has read it.
		keepOpen bool
	}{
		{
			name:     "cancel",
			keepOpen: true,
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
		{
			name: "duplicate watch ID",
			open: func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
				return &createdAtWatcher{mockWatcher: newMockWatcher(1, 0), created: 7}, nil
			},
			reqs: []*pb.WatchRequest{createReq("/k", 3, false), createReq("/k", 3, false)},
		},
		{
			name: "watch that cannot answer progress",
			open: func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
				return silentStreamWatcher{newMockWatcher(1, 0)}, nil
			},
			reqs: []*pb.WatchRequest{createReq("/k", 3, false)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: tc.open}, mvccSvc: failingRevisionMVCC(readErr), clusterID: 1, memberID: 2}
			stream := newMockWatchStream(context.Background())
			for _, r := range tc.reqs {
				stream.recvCh <- r
			}
			if !tc.keepOpen {
				close(stream.recvCh)
			}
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

// TestWatch_EndedWatchRevisionReadFailsEndsStream proves a watch that ends
// with an error while the current revision cannot be read sends no Canceled
// response with a guessed revision: the stream ends with the read error.
func TestWatch_EndedWatchRevisionReadFailsEndsStream(t *testing.T) {
	readErr := errors.New("read failed")
	w := &createdAtWatcher{mockWatcher: newMockWatcher(1, 0), created: 7}
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return w, nil }
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: failingRevisionMVCC(readErr), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 3, false)
	waitFor(t, "created", func() bool { return len(stream.getSent()) >= 1 })
	w.end(errors.New("overflow"))
	if err := <-done; !errors.Is(err, readErr) {
		t.Fatalf("Watch err = %v, want %v", err, readErr)
	}
	for _, resp := range stream.getSent() {
		if resp.Canceled {
			t.Fatalf("sent %+v, want no Canceled response", resp)
		}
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
	srv := &watchServer{mvccSvc: revisionMVCC(0), hasLeader: func(context.Context) bool { return true }, leaderCheckInterval: time.Hour}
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
