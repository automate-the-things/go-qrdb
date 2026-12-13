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
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/metadata"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// watchServer implements etcdserverpb.WatchServer by delegating to
// qrdb's WatchServicer with per-stream watch ID multiplexing.
type watchServer struct {
	pb.UnimplementedWatchServer
	watchSvc  service.WatchServicer
	mvccSvc   service.MVCCKVServicer
	clusterID uint64
	memberID  uint64

	// hasLeader reports whether the database's raft group has a leader.
	// nil means the server always has one (a single-node group).
	hasLeader func(context.Context) bool
}

// refuseWithoutLeader answers a stream opened with etcd's require-leader
// metadata (clientv3.WithRequireLeader) with ErrGRPCNoLeader when the
// database's raft group has no leader, as etcd does.
func (s *watchServer) refuseWithoutLeader(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil
	}
	ks := md.Get(rpctypes.MetadataRequireLeaderKey)
	if len(ks) == 0 || ks[0] != rpctypes.MetadataHasLeader {
		return nil
	}
	if s.hasLeader == nil || s.hasLeader(ctx) {
		return nil
	}
	return rpctypes.ErrGRPCNoLeader
}

// serialWatchStream serializes Send on one Watch stream. gRPC forbids
// concurrent sends on a stream, and a stream's responses come from its
// request loop and from one forwarding goroutine per watch.
type serialWatchStream struct {
	pb.Watch_WatchServer
	mu sync.Mutex
}

// Send sends resp, one caller at a time.
func (s *serialWatchStream) Send(resp *pb.WatchResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Watch_WatchServer.Send(resp)
}

// invalidWatchID is the watch ID etcd answers a failed create with.
const invalidWatchID = -1

// Watch handles the bidirectional Watch stream. Each stream can
// create/cancel multiple watches identified by watch IDs.
func (s *watchServer) Watch(raw pb.Watch_WatchServer) error {
	stream := &serialWatchStream{Watch_WatchServer: raw}
	ctx := stream.Context()
	if err := s.refuseWithoutLeader(ctx); err != nil {
		return err
	}

	var (
		mu       sync.Mutex
		watchers = make(map[int64]watch.Watcher) // watchID -> Watcher
		nextID   atomic.Int64
	)
	nextID.Store(1)

	// Cleanup all watchers on stream close.
	defer func() {
		mu.Lock()
		for _, w := range watchers {
			_ = w.Close()
		}
		mu.Unlock()
	}()

	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}

		switch uv := req.RequestUnion.(type) {
		case *pb.WatchRequest_CreateRequest:
			cr := uv.CreateRequest
			if len(cr.Key) == 0 {
				if sendErr := s.failCreate(stream, "key is required"); sendErr != nil {
					return sendErr
				}
				continue
			}

			watchID := cr.WatchId
			if watchID == 0 {
				watchID = nextID.Add(1) - 1
			}

			if len(cr.RangeEnd) > 0 && !bytes.Equal(cr.RangeEnd, rangeEndAll) && bytes.Compare(cr.Key, cr.RangeEnd) >= 0 {
				if sendErr := s.failCreate(stream, "range_end must be greater than key"); sendErr != nil {
					return sendErr
				}
				continue
			}

			w, watchErr := s.openWatch(ctx, cr)
			if watchErr != nil {
				if sendErr := s.refuseCreate(stream, watchID, watchErr); sendErr != nil {
					return sendErr
				}
				continue
			}

			mu.Lock()
			watchers[watchID] = w
			mu.Unlock()

			// Send created response, at the revision the watch opened on.
			if sendErr := stream.Send(&pb.WatchResponse{
				Header:  responseHeader(s.clusterID, s.memberID, s.currentRevision(ctx), 0),
				WatchId: watchID,
				Created: true,
			}); sendErr != nil {
				return sendErr
			}

			// Start goroutine to forward events.
			go s.forwardEvents(stream, watchID, w)
			if cr.ProgressNotify {
				go notifyProgress(ctx, w)
			}

		case *pb.WatchRequest_CancelRequest:
			cancelID := uv.CancelRequest.WatchId
			mu.Lock()
			if w, ok := watchers[cancelID]; ok {
				_ = w.Close()
				delete(watchers, cancelID)
			}
			mu.Unlock()

			if sendErr := stream.Send(&pb.WatchResponse{
				Header:   responseHeader(s.clusterID, s.memberID, s.currentRevision(ctx), 0),
				WatchId:  cancelID,
				Canceled: true,
			}); sendErr != nil {
				return sendErr
			}

		case *pb.WatchRequest_ProgressRequest:
			// Every watch answers in its own order, behind the events it
			// has already been handed, with a revision none of them runs
			// ahead of; forwardEvents sends each answer as an eventless
			// response, which the client reads as a progress notification.
			mu.Lock()
			for _, w := range watchers {
				watch.RequestProgress(w)
			}
			mu.Unlock()
		}
	}
}

// progressNotifyInterval is how often a watch created with progress_notify
// is sent a progress notification: etcd's default.
var progressNotifyInterval = 10 * time.Minute

// notifyProgress requests a progress response from w every
// progressNotifyInterval until ctx is done.
func notifyProgress(ctx context.Context, w watch.Watcher) {
	t := time.NewTicker(progressNotifyInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			watch.RequestProgress(w)
		}
	}
}

// rangeEndAll is etcd's range_end for every key at or after key.
var rangeEndAll = []byte{0}

// watchFragmentBytes is the size past which a watch that asked for fragment
// gets a revision's events split over several responses: etcd's default
// request size limit, which bounds its own unfragmented responses.
const watchFragmentBytes = 1536 * 1024

// openWatch opens the watch cr asks for. The key range is the hub's to
// match, never filtered here: no range_end is the single key; range_end
// "\x00" every key at or after key; the end of key's prefix a prefix watch;
// any other range_end a prefix watch on the longest prefix key and
// range_end share, narrowed to [key, range_end) with watch.WithRange. Every
// key of the range is under that prefix, so a database namespace and a
// confinement that wrap prefix watches wrap the range alike. cr's
// range_end is above key (Watch refuses the rest).
func (s *watchServer) openWatch(ctx context.Context, cr *pb.WatchCreateRequest) (watch.Watcher, error) {
	opts := watchOptions(cr)
	switch {
	case len(cr.RangeEnd) == 0:
		return s.watchSvc.Watch(ctx, string(cr.Key), opts...)
	case bytes.Equal(cr.RangeEnd, rangeEndAll):
		return s.watchSvc.WatchPrefix(ctx, "", append(opts, watch.WithRange(cr.Key, nil))...)
	case bytes.Equal(cr.RangeEnd, keyPrefixEnd(cr.Key)):
		return s.watchSvc.WatchPrefix(ctx, string(cr.Key), opts...)
	}
	n := commonPrefixLen(cr.Key, cr.RangeEnd)
	return s.watchSvc.WatchPrefix(ctx, string(cr.Key[:n]),
		append(opts, watch.WithRange(cr.Key[n:], cr.RangeEnd[n:]))...)
}

// watchOptions maps cr's start revision, prev_kv, filters and fragment to
// the hub's watch options.
func watchOptions(cr *pb.WatchCreateRequest) []watch.WatchOption {
	var opts []watch.WatchOption
	if cr.StartRevision > 0 {
		opts = append(opts, watch.WithStartRevision(cr.StartRevision))
	}
	if cr.PrevKv {
		opts = append(opts, watch.WithPrevKV())
	}
	for _, f := range cr.Filters {
		switch f {
		case pb.WatchCreateRequest_NOPUT:
			opts = append(opts, watch.WithFilters(watch.WatchFilterNoPut))
		case pb.WatchCreateRequest_NODELETE:
			opts = append(opts, watch.WithFilters(watch.WatchFilterNoDelete))
		}
	}
	if cr.Fragment {
		opts = append(opts, watch.WithFragment(watchFragmentBytes))
	}
	return opts
}

// keyPrefixEnd is the range_end etcd's clients send for a prefix watch on
// prefix: prefix with its last byte below 0xff incremented and the rest
// dropped, or "\x00" (every key) when there is none.
func keyPrefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return rangeEndAll
}

// commonPrefixLen is the length of the longest prefix a and b share.
func commonPrefixLen(a, b []byte) int {
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return n
}

// refuseCreate answers a create request the watch service refused, in etcd's
// shapes. A start revision at or below the compaction floor is etcd's
// compacted watch: the watch is created, then cancelled by a response
// carrying the floor as its CompactRevision, which an etcd client reports as
// ErrCompacted. Any other refusal is etcd's failed create: Created and
// Canceled with the reason and no watch ID, which an etcd client reports as
// the watch's error.
func (s *watchServer) refuseCreate(stream pb.Watch_WatchServer, watchID int64, watchErr error) error {
	rev := s.currentRevision(stream.Context())
	if compacted, ok := compactedResponse(s.clusterID, s.memberID, rev, watchID, watchErr); ok {
		if err := stream.Send(&pb.WatchResponse{
			Header:  responseHeader(s.clusterID, s.memberID, rev, 0),
			WatchId: watchID,
			Created: true,
		}); err != nil {
			return err
		}
		return stream.Send(compacted)
	}
	return s.failCreate(stream, watchErr.Error())
}

// failCreate answers a create request with etcd's failed create: Created and
// Canceled, with no watch ID and the reason. An etcd client matches it to its
// pending create and reports the reason as the watch's error; a response
// without Created matches no pending create, and the client waits forever.
func (s *watchServer) failCreate(stream pb.Watch_WatchServer, reason string) error {
	return stream.Send(&pb.WatchResponse{
		Header:       responseHeader(s.clusterID, s.memberID, 0, 0),
		WatchId:      invalidWatchID,
		Created:      true,
		Canceled:     true,
		CancelReason: reason,
	})
}

// compactedResponse builds etcd's compacted-watch response for watch id when
// err is a compaction refusal carrying a floor, and reports false otherwise.
func compactedResponse(clusterID, memberID uint64, rev, id int64, err error) (*pb.WatchResponse, bool) {
	var compacted *watch.CompactedError
	if !errors.As(err, &compacted) || compacted.CompactRevision <= 0 {
		return nil, false
	}
	return &pb.WatchResponse{
		Header:          responseHeader(clusterID, memberID, rev, 0),
		WatchId:         id,
		CompactRevision: compacted.CompactRevision,
		Canceled:        true,
	}, true
}

// currentRevision is the database's current revision, which etcd carries in
// the header of a watch's Created and Canceled responses. A listener with no
// MVCC service, or a read that fails, answers 0, as the header did before.
func (s *watchServer) currentRevision(ctx context.Context) int64 {
	if s.mvccSvc == nil {
		return 0
	}
	rev, err := s.mvccSvc.CurrentRevision(ctx)
	if err != nil {
		return 0
	}
	return rev
}

// forwardEvents reads from a qrdb Watcher and sends etcd WatchResponses
// on the stream. The goroutine exits when the watcher's event channel
// is closed or a send error occurs. A watch that ends for a reason -- the
// compaction floor outrunning its replay, an overflowed consumer -- is
// cancelled on the stream so the client learns it ended: with the floor as
// CompactRevision for a compaction, else with the reason. A watch closed
// cleanly (a cancel request, the stream ending) sends nothing here.
func (s *watchServer) forwardEvents(stream pb.Watch_WatchServer, id int64, watcher watch.Watcher) {
	defer func() {
		err := watcher.Err()
		if err == nil {
			return
		}
		rev := s.currentRevision(stream.Context())
		if compacted, ok := compactedResponse(s.clusterID, s.memberID, rev, id, err); ok {
			_ = stream.Send(compacted)
			return
		}
		_ = stream.Send(&pb.WatchResponse{
			Header:       responseHeader(s.clusterID, s.memberID, rev, 0),
			WatchId:      id,
			Canceled:     true,
			CancelReason: err.Error(),
		})
	}()

	for resp := range watcher.Events() {
		// The hub's Created response opens a replay; etcd's created
		// response was already sent when the watch was opened, and a
		// second, eventless one reads to a client as a progress notify.
		if resp.Created {
			continue
		}
		etcdEvents := make([]*mvccpb.Event, 0, len(resp.Events))
		for _, evt := range resp.Events {
			if evt == nil {
				continue
			}
			evtType := mvccpb.PUT
			if evt.Type == watch.EventDelete {
				evtType = mvccpb.DELETE
			}
			etcdEvt := &mvccpb.Event{
				Type: evtType,
				Kv:   kvToEtcd(evt.Kv),
			}
			if evt.PrevKv != nil {
				etcdEvt.PrevKv = kvToEtcd(evt.PrevKv)
			}
			etcdEvents = append(etcdEvents, etcdEvt)
		}

		if sendErr := stream.Send(&pb.WatchResponse{
			Header:   responseHeader(s.clusterID, s.memberID, resp.Revision, 0),
			WatchId:  id,
			Events:   etcdEvents,
			Fragment: resp.Fragment,
		}); sendErr != nil {
			return
		}
	}
}
