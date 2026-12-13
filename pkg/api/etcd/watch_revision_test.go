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
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestWatch_CreatedAndCanceledCarryCurrentRevision proves an etcd watch's
// Created and Canceled responses carry the database's current revision.
func TestWatch_CreatedAndCanceledCarryCurrentRevision(t *testing.T) {
	const rev = 42
	open := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return newMockWatcher(1, 0), nil
	}
	srv := &watchServer{
		watchSvc: &mockWatchServicer{watchFn: open, watchPrefixFn: open},
		mvccSvc: &mockMVCCKVServicer{currentRevisionFn: func(context.Context) (int64, error) {
			return rev, nil
		}},
		clusterID: 1,
		memberID:  2,
	}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte("/k"), WatchId: 7},
	}}
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 7},
	}}
	stream.recvErr = io.EOF
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Watch(stream)
	}()

	// The watch's forwarder answers the cancel once the watcher has ended;
	// the stream stays open until it has.
	var created, canceled *pb.WatchResponse
	for deadline := time.Now().Add(5 * time.Second); canceled == nil && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		for _, r := range stream.getSent() {
			switch {
			case r.Created:
				created = r
			case r.Canceled:
				canceled = r
			}
		}
	}
	close(stream.recvCh)
	<-done
	if created == nil || created.Header.Revision != rev {
		t.Fatalf("Created = %+v, want header revision %d", created, rev)
	}
	if canceled == nil || canceled.Header.Revision != rev {
		t.Fatalf("Canceled = %+v, want header revision %d", canceled, rev)
	}
}
