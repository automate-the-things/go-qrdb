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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// hookStream is a mock stream that runs onSend after recording each
// response, outside its own lock.
type hookStream struct {
	*mockWatchStream
	onSend func(n int, resp *pb.WatchResponse)
	count  atomic.Int32
}

func (s *hookStream) Send(resp *pb.WatchResponse) error {
	if err := s.mockWatchStream.Send(resp); err != nil {
		return err
	}
	if s.onSend != nil {
		s.onSend(int(s.count.Add(1)), resp)
	}
	return nil
}

func putEvent(key string, rev int64) *watch.Event {
	return &watch.Event{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(key), ModRevision: rev}}
}

// runForwarder runs forwardEvents to its end, failing after 5s.
func runForwarder(t *testing.T, srv *watchServer, stream pb.Watch_WatchServer, id int64, w watch.Watcher, cancelled *atomic.Bool, release func(), fail func(error)) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		srv.forwardEvents(stream, id, w, cancelled, release, fail)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("forwardEvents did not return")
	}
}

// TestForwardEvents_FragmentsAreNotInterleaved (finding 5): another
// watch's response sent on the same stream while a revision's fragments
// are being sent lands after the last fragment, not between them.
func TestForwardEvents_FragmentsAreNotInterleaved(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	base := &hookStream{mockWatchStream: newMockWatchStream(context.Background())}
	ss := &serialWatchStream{Watch_WatchServer: base}
	var other sync.WaitGroup
	base.onSend = func(n int, _ *pb.WatchResponse) {
		if n != 1 {
			return
		}
		// The other watch tries to send right after the first fragment;
		// give it time to win the stream if nothing holds it.
		other.Add(1)
		go func() {
			defer other.Done()
			_ = ss.Send(&pb.WatchResponse{WatchId: 2})
		}()
		time.Sleep(50 * time.Millisecond)
	}

	mw := newMockWatcher(1, 3)
	mw.events <- watch.WatchResponse{Revision: 9, Events: []*watch.Event{putEvent("a", 9)}, Fragment: true}
	mw.events <- watch.WatchResponse{Revision: 9, Events: []*watch.Event{putEvent("b", 9)}, Fragment: true}
	mw.events <- watch.WatchResponse{Revision: 9, Events: []*watch.Event{putEvent("c", 9)}}
	_ = mw.Close()

	runForwarder(t, srv, ss, 1, mw, nil, func() {}, func(error) {})
	other.Wait()

	sent := base.getSent()
	if len(sent) != 4 {
		t.Fatalf("sent %d responses, want 4", len(sent))
	}
	for i := 0; i < 3; i++ {
		if sent[i].WatchId != 1 {
			t.Fatalf("response %d is watch %d, want the fragments of watch 1 first: %v", i, sent[i].WatchId, sent)
		}
	}
	if !sent[0].Fragment || !sent[1].Fragment || sent[2].Fragment {
		t.Fatalf("fragment flags = %v %v %v, want true true false", sent[0].Fragment, sent[1].Fragment, sent[2].Fragment)
	}
	if sent[3].WatchId != 2 {
		t.Fatalf("last response is watch %d, want 2", sent[3].WatchId)
	}
}

// TestForwardEvents_NothingAfterClientCancel (finding 3): once the
// client's cancel is answered, events still buffered in the watcher are
// not sent, and no second Canceled follows.
func TestForwardEvents_NothingAfterClientCancel(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	mw := newMockWatcher(1, 2)
	mw.events <- watch.WatchResponse{Revision: 8, Events: []*watch.Event{putEvent("a", 8)}}
	mw.end(errors.New("watch ended"))

	cancelled := new(atomic.Bool)
	cancelled.Store(true)
	released := false
	runForwarder(t, srv, stream, 1, mw, cancelled, func() { released = true }, func(err error) {
		t.Errorf("fail(%v) after a client cancel", err)
	})
	if sent := stream.getSent(); len(sent) != 0 {
		t.Fatalf("sent %d responses after the client's cancel, want none: %v", len(sent), sent)
	}
	if !released {
		t.Fatal("the watch's ID was not released")
	}
}

// TestWatch_CancelAnswersBeforeLaterEvents (finding 3): through the
// listener, the Canceled response for a client cancel is the watch's last
// response, even though the watcher still had a buffered event.
func TestWatch_CancelAnswersBeforeLaterEvents(t *testing.T) {
	mw := newMockWatcher(1, 4)
	svc := &mockWatchServicer{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return mw, nil
		},
	}
	srv := &watchServer{watchSvc: svc, mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte("k"), WatchId: 5},
	}}
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 5},
	}}
	close(stream.recvCh)
	_ = srv.Watch(stream)

	sent := stream.getSent()
	canceledAt := -1
	for i, resp := range sent {
		if resp.WatchId != 5 {
			continue
		}
		if canceledAt >= 0 {
			t.Fatalf("response %d for watch 5 follows its Canceled: %v", i, sent)
		}
		if resp.Canceled {
			canceledAt = i
		}
	}
	if canceledAt < 0 {
		t.Fatalf("no Canceled for watch 5: %v", sent)
	}
}

// TestForwardEvents_ReleaseInsideFinalUnit (finding 3): the watch's ID is
// freed inside the unit of its Canceled response, so a watch that reuses
// the ID cannot get its Created response out before the old Canceled.
func TestForwardEvents_ReleaseInsideFinalUnit(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	base := newMockWatchStream(context.Background())
	ss := &serialWatchStream{Watch_WatchServer: base}
	mw := newMockWatcher(5, 0)
	mw.end(errors.New("watch ended"))

	var reuse sync.WaitGroup
	release := func() {
		// The reused watch's Created goes out as soon as the ID is free.
		reuse.Add(1)
		go func() {
			defer reuse.Done()
			_ = ss.Send(&pb.WatchResponse{WatchId: 5, Created: true})
		}()
		time.Sleep(50 * time.Millisecond)
	}
	runForwarder(t, srv, ss, 5, mw, nil, release, func(err error) { t.Errorf("fail(%v)", err) })
	reuse.Wait()

	sent := base.getSent()
	if len(sent) != 2 || !sent[0].Canceled || !sent[1].Created {
		t.Fatalf("responses = %v, want the old Canceled then the new Created", sent)
	}
}

// TestForwardEvents_SendFailureFailsStreamAndClosesWatcher (finding 6): a
// failed send ends the stream through fail and closes the watcher.
func TestForwardEvents_SendFailureFailsStreamAndClosesWatcher(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	sendErr := errors.New("send failed")
	stream.sendErr = sendErr
	mw := newMockWatcher(1, 1)
	mw.events <- watch.WatchResponse{Revision: 9, Events: []*watch.Event{putEvent("a", 9)}}

	var failed error
	released := false
	runForwarder(t, srv, stream, 1, mw, nil, func() { released = true }, func(err error) { failed = err })
	if !errors.Is(failed, sendErr) {
		t.Fatalf("fail got %v, want %v", failed, sendErr)
	}
	if !released {
		t.Fatal("the watch's ID was not released")
	}
	mw.mu.Lock()
	closed := mw.closed
	mw.mu.Unlock()
	if !closed {
		t.Fatal("the watcher is still open after the send failure")
	}
}

// TestWatchServer_NoRevisionSourceIsUnavailable (finding 8): a listener
// with watches but no MVCC service refuses to name a revision instead of
// reporting revision 0.
func TestWatchServer_NoRevisionSourceIsUnavailable(t *testing.T) {
	srv := &watchServer{clusterID: 1, memberID: 2}
	rev, err := srv.currentRevision(context.Background())
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("currentRevision = (%d, %v), want Unavailable", rev, err)
	}
}
