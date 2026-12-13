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
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestWatch_ProgressNotifyRequestsProgress proves a watch created with
// progress_notify is asked for its progress every interval, and that the
// asking stops with the stream.
func TestWatch_ProgressNotifyRequestsProgress(t *testing.T) {
	w := &progressWatcher{mockWatcher: newMockWatcher(1, 0)}
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return w, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := &watchServer{mvccSvc: revisionMVCC(0), watchSvc: &mockWatchServicer{watchFn: open}, clusterID: 1, memberID: 2, progressInterval: time.Millisecond}
	stream := newMockWatchStream(ctx)
	stream.recvErr = io.EOF
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte("/k"), WatchId: 3, ProgressNotify: true},
	}}
	done := make(chan error, 1)
	go func() { done <- srv.Watch(stream) }()

	deadline := time.Now().Add(5 * time.Second)
	for w.requests.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("progress requests = %d after 5s, want at least 2", w.requests.Load())
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	close(stream.recvCh)
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatalf("Watch err = %v, want io.EOF", err)
	}
}

// TestWatch_CurrentRevisionReadFails proves a failed revision read is never
// answered as revision 0: a watch that cannot report its registration
// revision gets no Created response, and the stream ends with the read error.
func TestWatch_CurrentRevisionReadFails(t *testing.T) {
	readErr := errors.New("read failed")
	w := newMockWatcher(1, 0)
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return w, nil
	}
	srv := &watchServer{
		watchSvc: &mockWatchServicer{watchFn: open},
		mvccSvc: &mockMVCCKVServicer{currentRevisionFn: func(context.Context) (int64, error) {
			return 0, readErr
		}},
		clusterID: 1,
		memberID:  2,
	}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte("/k"), WatchId: 5},
	}}
	stream.recvErr = io.EOF
	close(stream.recvCh)
	if err := srv.Watch(stream); !errors.Is(err, readErr) {
		t.Fatalf("Watch err = %v, want %v", err, readErr)
	}
	if sent := stream.getSent(); len(sent) != 0 {
		t.Fatalf("sent = %+v, want nothing sent on a failed revision read", sent)
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if !closed {
		t.Fatal("the opened watch was left open")
	}
}

// TestWatch_RangeEndRefusalSendFails proves a send failure while refusing a
// create with a range_end not above its key ends the stream with that error.
func TestWatch_RangeEndRefusalSendFails(t *testing.T) {
	sendErr := errors.New("send failed")
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.sendErr = sendErr
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte("/b"), RangeEnd: []byte("/a")},
	}}
	close(stream.recvCh)
	if err := srv.Watch(stream); !errors.Is(err, sendErr) {
		t.Fatalf("Watch err = %v, want %v", err, sendErr)
	}
}

// leaderlessMVCC is an MVCC service whose Raft group reports no leader.
type leaderlessMVCC struct{ *mockMVCCKVServicer }

func (leaderlessMVCC) HasLeader() bool { return false }

// leaderedMVCC is an MVCC service whose Raft group reports a leader.
type leaderedMVCC struct{ *mockMVCCKVServicer }

func (leaderedMVCC) HasLeader() bool { return true }

// TestMVCCLeaderCheck proves the listener's require-leader check asks the
// MVCC service, and takes only a positive report as a leader: a service that
// cannot say has none.
func TestMVCCLeaderCheck(t *testing.T) {
	if mvccLeaderCheck(&mockMVCCKVServicer{})(context.Background()) {
		t.Fatal("a service with no leader report: want no leader")
	}
	if mvccLeaderCheck(nil)(context.Background()) {
		t.Fatal("no service: want no leader")
	}
	if !mvccLeaderCheck(leaderedMVCC{&mockMVCCKVServicer{}})(context.Background()) {
		t.Fatal("a service with a leader: want a leader")
	}
	if mvccLeaderCheck(leaderlessMVCC{&mockMVCCKVServicer{}})(context.Background()) {
		t.Fatal("a leaderless service: want no leader")
	}
}

// TestAuthNotEnabledError_Message proves the Auth refusal's message.
func TestAuthNotEnabledError_Message(t *testing.T) {
	if got := (&AuthNotEnabledError{}).Error(); got != "etcd: authentication is not enabled" {
		t.Fatalf("Error() = %q", got)
	}
}
