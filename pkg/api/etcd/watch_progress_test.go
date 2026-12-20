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
	"io"
	"sync/atomic"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// progressWatcher counts the progress requests it is handed.
type progressWatcher struct {
	*mockWatcher
	requests atomic.Int32
}

func (w *progressWatcher) RequestProgress() { w.requests.Add(1) }

// TestWatch_ProgressRequestReachesEveryWatch proves a ProgressRequest asks
// every watch on the stream for its progress response.
func TestWatch_ProgressRequestReachesEveryWatch(t *testing.T) {
	ws := []*progressWatcher{{mockWatcher: newMockWatcher(1, 0)}, {mockWatcher: newMockWatcher(2, 0)}}
	var n atomic.Int32
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return ws[n.Add(1)-1], nil
	}
	srv := &watchServer{watchSvc: &mockWatchServicer{watchFn: open}, mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	for _, id := range []int64{1, 2} {
		stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{Key: []byte("/k"), WatchId: id},
		}}
	}
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_ProgressRequest{
		ProgressRequest: &pb.WatchProgressRequest{},
	}}
	stream.recvErr = io.EOF
	close(stream.recvCh)
	_ = srv.Watch(stream)

	for i, w := range ws {
		if got := w.requests.Load(); got != 1 {
			t.Fatalf("watch %d got %d progress requests, want 1", i+1, got)
		}
	}
}

// TestForwardEvents_ProgressIsEventless proves a hub progress response
// reaches the client as an eventless response at its revision, which an
// etcd client reads as a progress notification.
func TestForwardEvents_ProgressIsEventless(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	mw := newMockWatcher(1, 1)
	mw.events <- watch.WatchResponse{Revision: 12, Progress: true}
	_ = mw.Close()
	srv.forwardEvents(stream, 4, testWatch(mw), nil, func(error) {})

	sent := stream.getSent()
	if len(sent) != 1 || len(sent[0].Events) != 0 || sent[0].Header.Revision != 12 ||
		sent[0].WatchId != 4 || sent[0].Created || sent[0].Canceled {
		t.Fatalf("sent = %+v, want one eventless response at revision 12", sent)
	}
}
