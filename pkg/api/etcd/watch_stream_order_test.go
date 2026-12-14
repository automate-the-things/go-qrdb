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

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

func putAt(rev int64, key string) *watch.Event {
	return &watch.Event{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(key), ModRevision: rev}}
}

// TestForwardEvents_FragmentsReachTheStreamAsOneUnit runs two watches on one
// stream. Watch 1's revision is split in two fragments; watch 2's response
// arrives between them. No response of watch 2 may land between watch 1's
// fragment and the end of its revision.
func TestForwardEvents_FragmentsReachTheStreamAsOneUnit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := serialized(newMockWatchStream(ctx))
	raw := stream.Watch_WatchServer.(*mockWatchStream)

	w1 := newMockWatcher(1, 4)
	w2 := newMockWatcher(2, 4)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); srv.forwardEvents(stream, 1, testWatch(w1), nil, func(error) {}) }()
	go func() { defer wg.Done(); srv.forwardEvents(stream, 2, testWatch(w2), nil, func(error) {}) }()

	w1.events <- watch.WatchResponse{Revision: 10, Events: []*watch.Event{putAt(10, "a")}, Fragment: true}
	waitFor(t, "watch 1 reads its fragment", func() bool { return len(w1.events) == 0 })
	w2.events <- watch.WatchResponse{Revision: 11, Events: []*watch.Event{putAt(11, "b")}}
	waitFor(t, "watch 2's response sent", func() bool {
		for _, r := range raw.getSent() {
			if r.WatchId == 2 {
				return true
			}
		}
		return false
	})
	w1.events <- watch.WatchResponse{Revision: 10, Events: []*watch.Event{putAt(10, "c")}}
	waitFor(t, "three responses sent", func() bool { return len(raw.getSent()) == 3 })
	_ = w1.Close()
	_ = w2.Close()
	wg.Wait()

	sent := raw.getSent()
	for i, r := range sent {
		if !r.Fragment {
			continue
		}
		if i+1 >= len(sent) || sent[i+1].WatchId != r.WatchId {
			t.Fatalf("watch %d's fragment at %d is followed by another watch's response: %v", r.WatchId, i, sent)
		}
	}
}

// TestForwardEvents_CutFragmentSequenceNeverSent ends a watch after the first
// fragment of a revision: the client must not receive a fragment whose
// revision never completes, only the watch's Canceled.
func TestForwardEvents_CutFragmentSequenceNeverSent(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(12), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	mw := newMockWatcher(3, 2)
	mw.events <- watch.WatchResponse{Revision: 10, Events: []*watch.Event{putAt(10, "a")}, Fragment: true}
	mw.end(watch.ErrWatcherOverflow)

	srv.forwardEvents(stream, 3, testWatch(mw), nil, func(error) {})

	sent := stream.getSent()
	if len(sent) != 1 || !sent[0].Canceled || sent[0].Header.Revision != 12 {
		t.Fatalf("sent %v, want only a Canceled at revision 12", sent)
	}
}

// TestForwardEvents_SendFailureClosesTheWatch fails the stream's send: the
// forwarder must close the watch, so the hub stops buffering for it, and
// report the failure so the stream ends.
func TestForwardEvents_SendFailureClosesTheWatch(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.sendErr = errors.New("send failed")
	mw := newMockWatcher(4, 1)
	mw.events <- watch.WatchResponse{Revision: 10, Events: []*watch.Event{putAt(10, "a")}}

	var failed error
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.forwardEvents(stream, 4, testWatch(mw), nil, func(err error) { failed = err })
	}()
	<-done

	mw.mu.Lock()
	closed := mw.closed
	mw.mu.Unlock()
	if !closed {
		t.Fatal("the watch was not closed after its send failed")
	}
	if failed == nil {
		t.Fatal("the send failure was not reported")
	}
}

// heldCloseWatcher is a watch whose Close only records the call: the test
// decides what the watch's channel still delivers before it closes, as the
// hub may deliver a buffered response after a cancel.
type heldCloseWatcher struct {
	*mockWatcher
	closeCalled chan struct{}
	once        sync.Once
}

func (w *heldCloseWatcher) Close() error {
	w.once.Do(func() { close(w.closeCalled) })
	return nil
}

// TestWatch_CancelIsTheWatchsLastResponse cancels a watch whose channel still
// delivers a response after the cancel, then creates a watch with the same
// ID. The client must read Created, Canceled, Created for the ID, and no
// event of the cancelled watch after its Canceled.
func TestWatch_CancelIsTheWatchsLastResponse(t *testing.T) {
	first := &heldCloseWatcher{mockWatcher: newMockWatcher(5, 2), closeCalled: make(chan struct{})}
	second := newMockWatcher(5, 1)
	var opened atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		if opened.Add(1) == 1 {
			return first, nil
		}
		return second, nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Watch(stream) }()

	stream.recvCh <- createReq("k", 5, false)
	waitFor(t, "Created", func() bool { return len(stream.getSent()) == 1 })
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 5},
	}}
	<-first.closeCalled
	first.events <- watch.WatchResponse{Revision: 8, Events: []*watch.Event{putAt(8, "k")}}
	_ = first.mockWatcher.Close()
	stream.recvCh <- createReq("k", 5, false)
	waitFor(t, "second Created", func() bool { return len(stream.getSent()) >= 3 })
	close(stream.recvCh)
	<-done

	var kinds []string
	for _, r := range stream.getSent() {
		switch {
		case r.Created:
			kinds = append(kinds, "created")
		case r.Canceled:
			kinds = append(kinds, "canceled")
		case len(r.Events) > 0:
			kinds = append(kinds, "events")
		}
	}
	want := []string{"created", "canceled", "created"}
	if len(kinds) < 3 || kinds[0] != want[0] || kinds[1] != want[1] || kinds[2] != want[2] {
		t.Fatalf("responses for watch 5 = %v, want %v first", kinds, want)
	}
	for _, k := range kinds {
		if k == "events" {
			t.Fatalf("an event of the cancelled watch reached the client: %v", kinds)
		}
	}
}

// TestWatch_NoRevisionSourceEndsTheStream opens a watch on a server with no
// MVCC service and a watch that does not report its registration revision:
// the stream must end with an error, not answer Created at revision 0.
func TestWatch_NoRevisionSourceEndsTheStream(t *testing.T) {
	mw := newMockWatcher(1, 1)
	srv := &watchServer{watchSvc: servingWatchServicer(mw), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- createReq("k", 0, false)
	close(stream.recvCh)

	err := srv.Watch(stream)
	if !errors.Is(err, errNoRevisionSource) {
		t.Fatalf("Watch = %v, want errNoRevisionSource", err)
	}
	for _, r := range stream.getSent() {
		if r.Created {
			t.Fatalf("Created sent without a revision source: %v", r)
		}
	}
}
