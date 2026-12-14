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

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

func putResp(rev int64, key string, fragment bool) watch.WatchResponse {
	return watch.WatchResponse{
		Revision: rev,
		Fragment: fragment,
		Events:   []*watch.Event{{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(key), ModRevision: rev}}},
	}
}

// A revision split into fragments goes out as one unit: a response of
// another watch on the same stream lands before or after it, never between
// its parts.
func TestForward_FragmentedRevisionIsNotInterleaved(t *testing.T) {
	srv := &watchServer{clusterID: 1, memberID: 2}
	raw := newMockWatchStream(context.Background())
	stream := &serialWatchStream{Watch_WatchServer: raw}
	a, b := newMockWatcher(1, 4), newMockWatcher(2, 4)
	doneA, doneB := make(chan struct{}), make(chan struct{})
	go func() {
		srv.forward(stream, 1, &streamWatch{w: a, stop: func() {}}, func() {}, func(error) {})
		close(doneA)
	}()
	go func() {
		srv.forward(stream, 2, &streamWatch{w: b, stop: func() {}}, func() {}, func(error) {})
		close(doneB)
	}()

	a.events <- putResp(5, "a1", true)
	b.events <- putResp(6, "b", false)
	waitFor(t, "watch 2's response sent", func() bool { return len(raw.getSent()) == 1 })
	a.events <- putResp(5, "a2", false)
	waitFor(t, "watch 1's revision sent", func() bool { return len(raw.getSent()) == 3 })

	sent := raw.getSent()
	if sent[0].WatchId != 2 || sent[1].WatchId != 1 || sent[2].WatchId != 1 {
		t.Fatalf("watch ids sent = %d,%d,%d, want 2,1,1", sent[0].WatchId, sent[1].WatchId, sent[2].WatchId)
	}
	if !sent[1].Fragment || sent[2].Fragment {
		t.Fatalf("fragment flags = %v,%v, want true,false", sent[1].Fragment, sent[2].Fragment)
	}
	_ = a.Close()
	_ = b.Close()
	<-doneA
	<-doneB
}

// Fragments of a revision whose last part never came are not sent: a client
// would wait forever for the rest.
func TestForward_UnfinishedFragmentsAreNotSent(t *testing.T) {
	srv := &watchServer{clusterID: 1, memberID: 2}
	raw := newMockWatchStream(context.Background())
	w := newMockWatcher(1, 2)
	w.events <- putResp(5, "a1", true)
	_ = w.Close()
	srv.forwardEvents(raw, 1, w, func() {}, func(error) {})
	if sent := raw.getSent(); len(sent) != 0 {
		t.Fatalf("sent %d responses, want none", len(sent))
	}
}

// A failed send ends the stream (fail gets the error), closes the watcher --
// no registration is left behind -- and frees the watch ID.
func TestForward_SendFailureClosesWatcherAndFailsStream(t *testing.T) {
	srv := &watchServer{clusterID: 1, memberID: 2}
	raw := newMockWatchStream(context.Background())
	sendErr := errors.New("send failed")
	raw.sendErr = sendErr
	w := newMockWatcher(1, 1)
	w.events <- putResp(5, "k", false)

	var failed error
	var released, stopped atomic.Bool
	stream := &serialWatchStream{Watch_WatchServer: raw}
	sw := &streamWatch{w: w, stop: func() { stopped.Store(true) }}
	srv.forward(stream, 1, sw, func() { released.Store(true) }, func(err error) { failed = err })

	if !errors.Is(failed, sendErr) {
		t.Fatalf("fail got %v, want %v", failed, sendErr)
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if !closed {
		t.Fatal("the watcher was left open after a failed send")
	}
	if !stopped.Load() || !released.Load() {
		t.Fatalf("notifier stopped=%v, id released=%v, want both", stopped.Load(), released.Load())
	}
}

// A cancel answers with Canceled, after which nothing of the watch is sent,
// and the ID it freed can open a new watch whose Created follows the
// Canceled.
func TestWatch_CancelThenReuseID(t *testing.T) {
	first, second := newMockWatcher(1, 4), newMockWatcher(2, 4)
	var opened atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		if opened.Add(1) == 1 {
			return first, nil
		}
		return second, nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	stream.recvCh <- createReq("/k", 5, false)
	waitFor(t, "first Created", func() bool { return len(stream.getSent()) == 1 })
	first.events <- putResp(7, "/k", false)
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 5},
	}}
	stream.recvCh <- createReq("/k", 5, false)
	waitFor(t, "second Created", func() bool {
		sent := stream.getSent()
		return len(sent) > 0 && sent[len(sent)-1].Created && opened.Load() == 2
	})
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}

	sent := stream.getSent()
	canceled := -1
	for i, r := range sent {
		switch {
		case r.Canceled:
			if canceled >= 0 {
				t.Fatalf("two Canceled responses: %+v", sent)
			}
			canceled = i
		case canceled >= 0 && !r.Created:
			t.Fatalf("response %d (%+v) of the cancelled watch came after its Canceled", i, r)
		}
	}
	if canceled < 1 || !sent[len(sent)-1].Created || sent[len(sent)-1].WatchId != 5 {
		t.Fatalf("responses = %+v, want Created, ..., Canceled, Created(5)", sent)
	}
}

// Watches opened over etcd get etcd's semantics: the events of one revision
// arrive in one response.
func TestWatchOptions_EtcdSemantics(t *testing.T) {
	h := watch.NewHub()
	defer h.Close()
	w, err := h.WatchPrefix(context.Background(), "p/", watchOptions(&pb.WatchCreateRequest{Key: []byte("p/")})...)
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	h.Publish(7, []watch.Change{
		{Type: watch.EventPut, Key: []byte("p/a"), KV: &kv.KeyValue{Key: []byte("p/a"), ModRevision: 7}},
		{Type: watch.EventPut, Key: []byte("p/b"), KV: &kv.KeyValue{Key: []byte("p/b"), ModRevision: 7}},
	})
	deadline := time.After(5 * time.Second)
	for {
		select {
		case resp := <-w.Events():
			if resp.Created || len(resp.Events) == 0 {
				continue
			}
			if len(resp.Events) != 2 {
				t.Fatalf("revision 7 came with %d events in its first response, want 2", len(resp.Events))
			}
			return
		case <-deadline:
			t.Fatal("no response for revision 7")
		}
	}
}
