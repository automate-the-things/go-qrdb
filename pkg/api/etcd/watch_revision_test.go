//go:build qrdb_etcd

// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package etcd

import (
	"context"
	"io"
	"testing"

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
	close(stream.recvCh)
	_ = srv.Watch(stream)

	var created, canceled *pb.WatchResponse
	for _, r := range stream.getSent() {
		switch {
		case r.Created:
			created = r
		case r.Canceled:
			canceled = r
		}
	}
	if created == nil || created.Header.Revision != rev {
		t.Fatalf("Created = %+v, want header revision %d", created, rev)
	}
	if canceled == nil || canceled.Header.Revision != rev {
		t.Fatalf("Canceled = %+v, want header revision %d", canceled, rev)
	}
}
