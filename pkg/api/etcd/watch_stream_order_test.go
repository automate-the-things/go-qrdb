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
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// part is one response of revision rev: a fragment unless last.
func part(rev int64, last bool) watch.WatchResponse {
	return watch.WatchResponse{
		Revision: rev,
		Fragment: !last,
		Events:   []*watch.Event{{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("k"), ModRevision: rev}}},
	}
}

// waitSent waits until stream has sent a response ok accepts.
func waitSent(t *testing.T, stream *mockWatchStream, ok func(*pb.WatchResponse) bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		for _, r := range stream.getSent() {
			if ok(r) {
				return
			}
		}
	}
	t.Fatalf("no such response in %+v", stream.getSent())
}

// TestForwardEvents_FragmentsOfTwoWatchesDoNotInterleave proves a
// revision's fragments go out as one unit: two watches multiplexed on one
// stream never send a part between another watch's parts.
func TestForwardEvents_FragmentsOfTwoWatchesDoNotInterleave(t *testing.T) {
	const revs, parts = 200, 3
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	raw := newMockWatchStream(context.Background())
	stream := &serialWatchStream{Watch_WatchServer: raw}
	var wg sync.WaitGroup
	for id := int64(1); id <= 2; id++ {
		mw := newMockWatcher(id, revs*parts)
		for rev := int64(1); rev <= revs; rev++ {
			for p := 1; p <= parts; p++ {
				mw.events <- part(rev, p == parts)
			}
		}
		_ = mw.Close()
		wg.Add(1)
		go func(id int64, mw *mockWatcher) {
			defer wg.Done()
			srv.forwardEvents(stream, id, &streamWatch{w: mw, stop: func() {}}, func() {}, func(err error) { t.Errorf("fail(%v)", err) })
		}(id, mw)
	}
	wg.Wait()
	sent := raw.getSent()
	if len(sent) != 2*revs*parts {
		t.Fatalf("sent %d responses, want %d", len(sent), 2*revs*parts)
	}
	for i := 1; i < len(sent); i++ {
		if sent[i-1].Fragment && sent[i].WatchId != sent[i-1].WatchId {
			t.Fatalf("response %d of watch %d falls inside watch %d's fragments", i, sent[i].WatchId, sent[i-1].WatchId)
		}
	}
}

// TestForwardEvents_SendFailureEndsStreamAndWatch proves a forwarder that
// cannot send fails the stream with the send error and closes its watcher.
func TestForwardEvents_SendFailureEndsStreamAndWatch(t *testing.T) {
	sendErr := errors.New("gone")
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	raw := newMockWatchStream(context.Background())
	raw.sendErr = sendErr
	mw := newMockWatcher(1, 1)
	mw.events <- part(4, true)
	var got error
	released := false
	srv.forwardEvents(&serialWatchStream{Watch_WatchServer: raw}, 1, &streamWatch{w: mw, stop: func() {}},
		func() { released = true }, func(err error) {
			if got == nil {
				got = err
			}
		})
	if !errors.Is(got, sendErr) {
		t.Fatalf("fail(%v), want %v", got, sendErr)
	}
	mw.mu.Lock()
	closed := mw.closed
	mw.mu.Unlock()
	if !closed {
		t.Fatal("forwarder left its watcher open")
	}
	if !released {
		t.Fatal("forwarder left its watch ID taken")
	}
}

// TestWatch_ReusedIDAfterCancel proves a watch ID reused after its cancel
// is answered in order: the old watch's Canceled before the new watch's
// Created, and nothing of the old watch after its Canceled.
func TestWatch_ReusedIDAfterCancel(t *testing.T) {
	first := newMockWatcher(1, 4)
	second := newMockWatcher(2, 4)
	opened := 0
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		opened++
		if opened == 1 {
			return first, nil
		}
		return second, nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(9), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvErr = io.EOF
	errc := make(chan error, 1)
	go func() { errc <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 5, false)
	waitSent(t, stream, func(r *pb.WatchResponse) bool { return r.Created })
	first.events <- part(10, false)
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 5},
	}}
	waitSent(t, stream, func(r *pb.WatchResponse) bool { return r.Canceled })
	stream.recvCh <- createReq("/k", 5, false)
	n := 0
	waitSent(t, stream, func(r *pb.WatchResponse) bool {
		if r.Created {
			n++
		}
		return r.Created && n == 2
	})
	close(stream.recvCh)
	if err := <-errc; err != io.EOF {
		t.Fatalf("Watch err = %v, want EOF", err)
	}

	var order []string
	for _, r := range stream.getSent() {
		switch {
		case r.Created:
			order = append(order, "created")
		case r.Canceled:
			order = append(order, "canceled")
		case len(r.Events) > 0:
			order = append(order, "event")
		}
		if r.CancelReason != "" {
			t.Fatalf("response %+v refuses the reused ID", r)
		}
	}
	if len(order) != 3 || order[0] != "created" || order[1] != "canceled" || order[2] != "created" {
		t.Fatalf("responses = %v, want created, canceled, created", order)
	}
}

// TestWatch_NoRevisionSource proves a Watch service with no MVCC service
// answers no revision: reading the current revision is an error, and the
// listener refuses to start such a service.
func TestWatch_NoRevisionSource(t *testing.T) {
	srv := &watchServer{clusterID: 1, memberID: 2}
	if rev, err := srv.currentRevision(context.Background()); !errors.Is(err, errNoRevisionSource) {
		t.Fatalf("currentRevision = %d, %v; want %v", rev, err, errNoRevisionSource)
	}
	s := newStartable("watchonly", "127.0.0.1:0", WithWatch(&mockWatchServicer{}))
	err := s.Start()
	if err == nil {
		s.Stop()
	}
	var startErr *StartError
	if !errors.As(err, &startErr) || !errors.Is(err, errNoRevisionSource) {
		t.Fatalf("Start() = %v, want a StartError for %v", err, errNoRevisionSource)
	}
}
