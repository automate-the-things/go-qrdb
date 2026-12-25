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
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/internal/watchrev"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// gatedWatchStream passes its first Send, then answers every later Send
// with failErr, or, when failErr is nil, holds it until gate closes.
type gatedWatchStream struct {
	*mockWatchStream
	failErr error
	gate    chan struct{}

	mu    sync.Mutex
	sends int
	held  chan struct{}
	once  sync.Once
}

func newGatedWatchStream(ctx context.Context, failErr error) *gatedWatchStream {
	return &gatedWatchStream{
		mockWatchStream: newMockWatchStream(ctx),
		failErr:         failErr,
		gate:            make(chan struct{}),
		held:            make(chan struct{}),
	}
}

func (s *gatedWatchStream) Send(resp *pb.WatchResponse) error {
	s.mu.Lock()
	s.sends++
	n := s.sends
	s.mu.Unlock()
	if n == 1 {
		return s.mockWatchStream.Send(resp)
	}
	if s.failErr != nil {
		return s.failErr
	}
	s.once.Do(func() { close(s.held) })
	<-s.gate
	return s.mockWatchStream.Send(resp)
}

func singleKeyWatchServer(w watch.Watcher, mvcc *mockMVCCKVServicer) *watchServer {
	svc := &mockWatchServicer{
		watchFn: func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
			return w, nil
		},
	}
	return &watchServer{watchSvc: svc, mvccSvc: mvcc, clusterID: 1, memberID: 2}
}

func cancelReq(id int64) *pb.WatchRequest {
	return &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: id},
	}}
}

// runWatch runs srv.Watch on stream and returns its error, or fails after 5s.
func runWatch(t *testing.T, srv *watchServer, stream pb.Watch_WatchServer) error {
	t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- srv.Watch(stream) }()
	select {
	case err := <-errc:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Watch did not return")
		return nil
	}
}

// Without the revision-stream option registered, a create is refused with
// the reason and the stream stays open. Not parallel: it swaps the package
// variable every etcd watch reads.
func TestWatch_CreateRefusedWithoutRevisionStreamOption(t *testing.T) {
	saved := watchrev.Stream
	watchrev.Stream = nil
	t.Cleanup(func() { watchrev.Stream = saved })

	srv := singleKeyWatchServer(newMockWatcher(1, 1), revisionMVCC(4))
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- createReq("k", 0, false)
	close(stream.recvCh)
	_ = srv.Watch(stream)

	sent := stream.getSent()
	if len(sent) != 1 || !sent[0].Canceled || !strings.Contains(sent[0].CancelReason, "revision-stream watch option not set") {
		t.Fatalf("sent = %+v, want one refusal naming the unset option", sent)
	}
}

// A cancel of a watch the stream does not hold is answered at the current
// revision; when that revision cannot be read the stream ends with the error.
func TestWatch_CancelOfUnknownWatchEndsOnRevisionFailure(t *testing.T) {
	t.Parallel()
	readErr := errors.New("disk gone")
	srv := singleKeyWatchServer(newMockWatcher(1, 1), &mockMVCCKVServicer{
		currentRevisionFn: func(context.Context) (int64, error) { return 0, readErr },
	})
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- cancelReq(7)
	if err := runWatch(t, srv, stream); !errors.Is(err, readErr) {
		t.Fatalf("Watch = %v, want %v", err, readErr)
	}
	close(stream.recvCh)
	if sent := stream.getSent(); len(sent) != 0 {
		t.Fatalf("sent = %+v, want nothing", sent)
	}
}

// A stream whose context ends while a cancel waits for the watch's last
// response ends with the context's error.
func TestWatch_CancelWaitEndsWithTheStreamContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := newGatedWatchStream(ctx, nil)
	defer close(stream.gate)
	defer close(stream.recvCh)
	srv := singleKeyWatchServer(newMockWatcher(1, 1), revisionMVCC(4))

	stream.recvCh <- createReq("k", 0, false)
	stream.recvCh <- cancelReq(1)
	go func() {
		<-stream.held // the watch's Canceled is held in Send
		cancel()
	}()
	if err := runWatch(t, srv, stream); !errors.Is(err, context.Canceled) {
		t.Fatalf("Watch = %v, want context.Canceled", err)
	}
	if sent := stream.getSent(); len(sent) != 1 || !sent[0].Created {
		t.Fatalf("sent = %+v, want only the Created", sent)
	}
}

// A watch whose last response cannot be sent ends the stream with the send
// error.
func TestWatch_FailedLastResponseEndsTheStream(t *testing.T) {
	t.Parallel()
	sendErr := errors.New("transport closed")
	stream := newGatedWatchStream(context.Background(), sendErr)
	defer close(stream.recvCh)
	srv := singleKeyWatchServer(newMockWatcher(1, 1), revisionMVCC(4))

	stream.recvCh <- createReq("k", 0, false)
	stream.recvCh <- cancelReq(1)
	if err := runWatch(t, srv, stream); !errors.Is(err, sendErr) {
		t.Fatalf("Watch = %v, want %v", err, sendErr)
	}
}
