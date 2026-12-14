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

	"github.com/jeremyhahn/go-qrdb/internal/watchhook"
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

	// leaderCheckInterval is how often a require-leader stream re-checks
	// its leader; zero is defaultLeaderCheckInterval.
	leaderCheckInterval time.Duration

	// progressInterval is how often a progress_notify watch is sent a
	// progress notification; zero is defaultProgressNotifyInterval.
	progressInterval time.Duration

	// liveNotifiers counts the progress notifiers running on this server's
	// streams, one per progress_notify watch until it ends.
	liveNotifiers atomic.Int64
}

// defaultLeaderCheckInterval is how often a require-leader stream checks that
// its raft group still has a leader.
const defaultLeaderCheckInterval = time.Second

// requiresLeader reports whether ctx carries etcd's require-leader metadata
// (clientv3.WithRequireLeader).
func requiresLeader(ctx context.Context) bool {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	ks := md.Get(rpctypes.MetadataRequireLeaderKey)
	return len(ks) > 0 && ks[0] == rpctypes.MetadataHasLeader
}

// refuseWithoutLeader answers a stream opened with etcd's require-leader
// metadata (clientv3.WithRequireLeader) with ErrGRPCNoLeader when the
// database's raft group has no leader, as etcd does.
func (s *watchServer) refuseWithoutLeader(ctx context.Context) error {
	if !requiresLeader(ctx) || s.hasLeader == nil || s.hasLeader(ctx) {
		return nil
	}
	return rpctypes.ErrGRPCNoLeader
}

// monitorLeader watches a require-leader stream's leader for the stream's
// life, as etcd does: the returned channel closes when the raft group is
// found without one, and the stream then ends with ErrGRPCNoLeader. It is nil
// (never closes) for a stream that did not ask, or a server that always has
// a leader. The check stops when done closes.
func (s *watchServer) monitorLeader(ctx context.Context, done <-chan struct{}) <-chan struct{} {
	if !requiresLeader(ctx) || s.hasLeader == nil {
		return nil
	}
	every := s.leaderCheckInterval
	if every <= 0 {
		every = defaultLeaderCheckInterval
	}
	lost := make(chan struct{})
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				if !s.hasLeader(ctx) {
					close(lost)
					return
				}
			}
		}
	}()
	return lost
}

// received is one Recv result of a watch stream.
type received struct {
	req *pb.WatchRequest
	err error
}

// receive reads stream's requests on their own goroutine, so the request
// loop can also end the stream when its leader is lost. It stops after the
// first error, or once done closes.
func receive(stream pb.Watch_WatchServer, done <-chan struct{}) <-chan received {
	ch := make(chan received)
	go func() {
		for {
			req, err := stream.Recv()
			select {
			case ch <- received{req: req, err: err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return ch
}

// streamWatch is one watch of a stream: the watcher, the stop of its
// progress notifier (a no-op for a watch without progress_notify), and
// whether the watch is over on the wire.
type streamWatch struct {
	w    watch.Watcher
	stop context.CancelFunc
	// over is set, under the stream's send lock, once the watch's last
	// response has gone out (or its stream failed): nothing of the watch
	// is sent after it, and its ID was freed in the same hold of the lock.
	over bool
}

// end closes the watch and stops its notifier.
func (sw *streamWatch) end() {
	sw.stop()
	_ = sw.w.Close()
}

// serialWatchStream serializes Send on one Watch stream. gRPC forbids
// concurrent sends on a stream, and a stream's responses come from its
// request loop and from one forwarding goroutine per watch. It is also the
// one writer that orders a watch's responses against the stream's other
// traffic: a revision's fragments go out as one unit, and a watch's last
// response, the release of its ID and any later Created for that ID follow
// one another on it.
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

// sendWatch sends resps, sw's responses, consecutively on the wire -- no
// other watch's response between them -- unless sw is already over.
func (s *serialWatchStream) sendWatch(sw *streamWatch, resps ...*pb.WatchResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sw.over {
		return nil
	}
	for _, r := range resps {
		if err := s.Watch_WatchServer.Send(r); err != nil {
			return err
		}
	}
	return nil
}

// sendLast ends sw on the wire, once: it frees sw's ID (release) and then
// sends last (nil sends nothing), in one hold of the send lock. A create
// that reuses the ID can be accepted as soon as it is freed, but its Created
// response waits for the lock, so it always follows last; and no response
// of sw follows last, since sendWatch refuses a watch that is over.
func (s *serialWatchStream) sendLast(sw *streamWatch, last *pb.WatchResponse, release func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sw.over {
		return nil
	}
	sw.over = true
	release()
	if last == nil {
		return nil
	}
	return s.Watch_WatchServer.Send(last)
}

// invalidWatchID is the watch ID etcd answers a failed create with.
const invalidWatchID = -1

// errDuplicateWatchID is etcd's reason for refusing a create whose explicit
// watch ID a live watch of the stream already holds.
const errDuplicateWatchID = "mvcc: duplicate watch ID provided on the WatchStream"

// errNoProgress refuses a create whose watch cannot answer a progress
// request.
const errNoProgress = "watch cannot answer progress requests"

// Watch handles the bidirectional Watch stream. Each stream can
// create/cancel multiple watches identified by watch IDs.
func (s *watchServer) Watch(raw pb.Watch_WatchServer) error {
	stream := &serialWatchStream{Watch_WatchServer: raw}
	ctx := stream.Context()
	if err := s.refuseWithoutLeader(ctx); err != nil {
		return err
	}

	var (
		mu      sync.Mutex
		watches = make(map[int64]*streamWatch) // watchID -> watch
		nextID  = int64(1)
		// failed closes on the first forwarder that cannot read the
		// current revision, and the stream ends with its error, failErr,
		// as it does on the request loop's own reads.
		failed   = make(chan struct{})
		failErr  error
		failOnce sync.Once
	)
	fail := func(err error) {
		failOnce.Do(func() {
			failErr = err
			close(failed)
		})
	}
	// release returns the freeing of id for a new watch, if sw still holds
	// it. serialWatchStream.sendLast runs it, so the ID is freed in the
	// same hold of the send lock as sw's last response.
	release := func(id int64, sw *streamWatch) func() {
		return func() {
			mu.Lock()
			if cur, ok := watches[id]; ok && cur == sw {
				delete(watches, id)
			}
			mu.Unlock()
		}
	}

	// Cleanup all watchers on stream close.
	defer func() {
		mu.Lock()
		for _, sw := range watches {
			sw.end()
		}
		mu.Unlock()
	}()

	done := make(chan struct{})
	defer close(done)
	reqs := receive(stream, done)
	leaderLost := s.monitorLeader(ctx, done)

	for {
		var req *pb.WatchRequest
		select {
		case <-leaderLost:
			return rpctypes.ErrGRPCNoLeader
		case <-failed:
			return failErr
		case r := <-reqs:
			if r.err != nil {
				return r.err
			}
			req = r.req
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

			if len(cr.RangeEnd) > 0 && !bytes.Equal(cr.RangeEnd, rangeEndAll) && bytes.Compare(cr.Key, cr.RangeEnd) >= 0 {
				if sendErr := s.failCreate(stream, "range_end must be greater than key"); sendErr != nil {
					return sendErr
				}
				continue
			}

			// Only this loop adds to watches, so an ID free here is still
			// free when the watch is added below.
			mu.Lock()
			watchID := cr.WatchId
			_, taken := watches[watchID]
			if watchID == 0 {
				// An automatic ID is the next one no watch of the stream
				// holds: explicit IDs do not advance nextID.
				for taken = true; taken; nextID++ {
					watchID = nextID
					_, taken = watches[watchID]
				}
			}
			mu.Unlock()
			if taken {
				if sendErr := s.failCreate(stream, errDuplicateWatchID); sendErr != nil {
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
			if !watch.AnswersProgress(w) {
				// A watch that cannot answer a progress request would
				// leave the client waiting for the answer forever.
				_ = w.Close()
				if sendErr := s.failCreate(stream, errNoProgress); sendErr != nil {
					return sendErr
				}
				continue
			}
			// The revision the watch registered at: every change above it
			// reaches the watch, so it is the Created header's revision.
			created, revErr := s.createdRevision(ctx, w)
			if revErr != nil {
				_ = w.Close()
				return revErr
			}

			wctx, stop := context.WithCancel(ctx)
			sw := &streamWatch{w: w, stop: stop}
			mu.Lock()
			watches[watchID] = sw
			mu.Unlock()

			if sendErr := stream.Send(&pb.WatchResponse{
				Header:  responseHeader(s.clusterID, s.memberID, created, 0),
				WatchId: watchID,
				Created: true,
			}); sendErr != nil {
				return sendErr
			}

			// Start goroutine to forward events.
			go s.forward(stream, watchID, sw, release(watchID, sw), fail)
			if cr.ProgressNotify {
				s.liveNotifiers.Add(1)
				go s.notifyProgress(wctx, w)
			}

		case *pb.WatchRequest_CancelRequest:
			cancelID := uv.CancelRequest.WatchId
			mu.Lock()
			sw, ok := watches[cancelID]
			mu.Unlock()
			rev, revErr := s.currentRevision(ctx)
			if revErr != nil {
				return revErr
			}
			canceled := &pb.WatchResponse{
				Header:   responseHeader(s.clusterID, s.memberID, rev, 0),
				WatchId:  cancelID,
				Canceled: true,
			}
			var sendErr error
			if ok {
				// The Canceled response ends the watch on the wire: it
				// marks the watch over in the same hold of the send lock,
				// so its forwarder sends nothing after it -- not even a
				// clean close racing it -- and frees the ID with it. The
				// watcher is closed after.
				sendErr = stream.sendLast(sw, canceled, release(cancelID, sw))
				sw.end()
			} else {
				sendErr = stream.Send(canceled)
			}
			if sendErr != nil {
				return sendErr
			}

		case *pb.WatchRequest_ProgressRequest:
			// Every watch answers in its own order, behind the events it
			// has already been handed, with a revision none of them runs
			// ahead of; forwardEvents sends each answer as an eventless
			// response, which the client reads as a progress notification.
			mu.Lock()
			for _, sw := range watches {
				watch.RequestProgress(sw.w)
			}
			mu.Unlock()
		}
	}
}

// defaultProgressNotifyInterval is how often a watch created with
// progress_notify is sent a progress notification: etcd's default.
const defaultProgressNotifyInterval = 10 * time.Minute

// notifyProgress requests a progress response from w every progress interval
// until ctx -- the watch's own, stopped when the watch is cancelled or ends --
// is done.
func (s *watchServer) notifyProgress(ctx context.Context, w watch.Watcher) {
	defer s.liveNotifiers.Add(-1)
	every := s.progressInterval
	if every <= 0 {
		every = defaultProgressNotifyInterval
	}
	t := time.NewTicker(every)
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

// watchOptions maps cr's start revision, prev_kv, filters, fragment and
// progress_notify to the hub's watch options. With progress_notify a watch
// gets the hub's Progress watermark, which forwardEvents sends as an
// eventless response at that revision: a client watching an idle range
// learns how far the store has gone without an event to tell it. Every etcd
// watch has the etcd semantics (internal/watchhook): a live revision's events
// in one response, and cancellation when the store recovers from a snapshot,
// as etcd cancels its watches on a restore.
func watchOptions(cr *pb.WatchCreateRequest) []watch.WatchOption {
	opts := []watch.WatchOption{etcdSemantics()}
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
	if cr.ProgressNotify {
		opts = append(opts, watch.WithProgressNotify())
	}
	return opts
}

// etcdSemantics is package watch's etcd-listener option, which is not public
// API (internal/watchhook).
func etcdSemantics() watch.WatchOption {
	return watchhook.EtcdSemantics.(func() watch.WatchOption)()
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
	rev, err := s.currentRevision(stream.Context())
	if err != nil {
		return err
	}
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
	rev, err := s.currentRevision(stream.Context())
	if err != nil {
		return err
	}
	return stream.Send(&pb.WatchResponse{
		Header:       responseHeader(s.clusterID, s.memberID, rev, 0),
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
// the header of its watch responses. A listener with no MVCC service answers
// 0. A failed read is returned, never answered as revision 0: the stream
// ends with it.
func (s *watchServer) currentRevision(ctx context.Context) (int64, error) {
	if s.mvccSvc == nil {
		return 0, nil
	}
	return s.mvccSvc.CurrentRevision(ctx)
}

// createdRevision is the revision w registered at, which the watch reports
// itself; a watch that cannot say gets the database's current revision.
func (s *watchServer) createdRevision(ctx context.Context, w watch.Watcher) (int64, error) {
	if rev, ok := watch.CreatedRevision(w); ok {
		return rev, nil
	}
	return s.currentRevision(ctx)
}

// forwardEvents forwards watcher's responses on stream as watch id, with
// finish as the release of the ID; see forward. It serves a watcher that is
// no streamWatch of a Watch loop yet.
func (s *watchServer) forwardEvents(stream pb.Watch_WatchServer, id int64, watcher watch.Watcher, finish func(), fail func(error)) {
	ss, ok := stream.(*serialWatchStream)
	if !ok {
		ss = &serialWatchStream{Watch_WatchServer: stream}
	}
	s.forward(ss, id, &streamWatch{w: watcher, stop: func() {}}, finish, fail)
}

// forward reads from sw's watcher and sends etcd WatchResponses on the
// stream. It exits when the watcher's event channel is closed or a send
// fails. A revision split into fragments is held until its last fragment and
// then sent as one unit (sendWatch), so no other watch's response lands
// between its parts; fragments of a revision the channel never finished are
// never sent.
//
// Whatever ended it, forward closes the watcher it owns -- a send failure
// leaves no registration, slot or wrapper behind -- and stops its notifier.
// A send failure is handed to the stream's owner (fail), which ends the
// stream with it. A watch that ended for a reason -- the compaction floor
// outrunning its replay, an overflowed consumer -- is cancelled on the stream
// so the client learns it ended: with the floor as CompactRevision for a
// compaction, else with the reason, and with the current revision in the
// header; when that cannot be read, fail ends the stream with the error and
// no Canceled response is sent. A watch closed cleanly (a cancel request,
// which sends its own Canceled; the stream ending) sends nothing here. In
// every case the ID is freed (release) in the same hold of the send lock as
// the last response (sendLast), so neither a later Created for the ID nor
// any response of this watch can come out of order with it.
func (s *watchServer) forward(stream *serialWatchStream, id int64, sw *streamWatch, release func(), fail func(error)) {
	var sendErr error
	defer func() {
		sw.end()
		if sendErr != nil {
			fail(sendErr)
			_ = stream.sendLast(sw, nil, release)
			return
		}
		last, err := s.lastResponse(stream.Context(), id, sw.w.Err())
		if err != nil {
			fail(err)
			_ = stream.sendLast(sw, nil, release)
			return
		}
		if err := stream.sendLast(sw, last, release); err != nil {
			fail(err)
		}
	}()

	var pending []*pb.WatchResponse
	for resp := range sw.w.Events() {
		// The hub's Created response opens a replay; etcd's created
		// response was already sent when the watch was opened, and a
		// second, eventless one reads to a client as a progress notify.
		if resp.Created {
			continue
		}
		pending = append(pending, &pb.WatchResponse{
			Header:   responseHeader(s.clusterID, s.memberID, resp.Revision, 0),
			WatchId:  id,
			Events:   etcdEvents(resp.Events),
			Fragment: resp.Fragment,
		})
		if resp.Fragment {
			continue
		}
		if sendErr = stream.sendWatch(sw, pending...); sendErr != nil {
			return
		}
		pending = nil
	}
}

// lastResponse is the Canceled response of watch id that ended with err, or
// nil when it ended cleanly (err nil). Its header carries the current
// revision; a failed read is returned.
func (s *watchServer) lastResponse(ctx context.Context, id int64, err error) (*pb.WatchResponse, error) {
	if err == nil {
		return nil, nil
	}
	rev, revErr := s.currentRevision(ctx)
	if revErr != nil {
		return nil, revErr
	}
	if compacted, ok := compactedResponse(s.clusterID, s.memberID, rev, id, err); ok {
		return compacted, nil
	}
	return &pb.WatchResponse{
		Header:       responseHeader(s.clusterID, s.memberID, rev, 0),
		WatchId:      id,
		Canceled:     true,
		CancelReason: err.Error(),
	}, nil
}

// etcdEvents converts a hub response's events to etcd's, skipping nil ones.
func etcdEvents(events []*watch.Event) []*mvccpb.Event {
	out := make([]*mvccpb.Event, 0, len(events))
	for _, evt := range events {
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
		out = append(out, etcdEvt)
	}
	return out
}
