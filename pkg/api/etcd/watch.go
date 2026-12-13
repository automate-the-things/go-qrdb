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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/internal/watchmode"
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

// streamWatch is one watch of a stream: the watcher and the stop of its
// progress notifier (a no-op for a watch without progress_notify).
// cancelled is set when the client cancelled the watch: its forwarder then
// sends no further event and ends with the Canceled response.
type streamWatch struct {
	w         watch.Watcher
	stop      context.CancelFunc
	cancelled *atomic.Bool
}

// end closes the watch and stops its notifier.
func (sw streamWatch) end() {
	sw.stop()
	_ = sw.w.Close()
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

// sendUnit sends resps back to back on stream, with no other response of
// the stream between them: a revision's fragments travel as one unit on a
// stream other watches share. pre, when not nil, runs inside the unit before
// the first send, and the unit is sent only when it returns true: a watch
// frees its ID there, so a create reusing the ID is answered only after the
// watch's last response, and a forwarder checks there that the client has
// not cancelled the watch.
func sendUnit(stream pb.Watch_WatchServer, pre func() bool, resps ...*pb.WatchResponse) error {
	send := stream.Send
	if ss, ok := stream.(*serialWatchStream); ok {
		ss.mu.Lock()
		defer ss.mu.Unlock()
		send = ss.Watch_WatchServer.Send
	}
	if pre != nil && !pre() {
		return nil
	}
	for _, resp := range resps {
		if err := send(resp); err != nil {
			return err
		}
	}
	return nil
}

// invalidWatchID is the watch ID etcd answers a failed create with.
const invalidWatchID = -1

// errDuplicateWatchID is etcd's reason for refusing a create whose explicit
// watch ID a live watch of the stream already holds.
const errDuplicateWatchID = "mvcc: duplicate watch ID provided on the WatchStream"

// errNoRevisionSource ends a watch stream that must report a revision on a
// listener with no MVCC service to read it from.
var errNoRevisionSource = status.Error(codes.Unavailable, "mvcc service not configured")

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
		watches = make(map[int64]streamWatch) // watchID -> watch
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
			sw := streamWatch{w: w, stop: stop, cancelled: new(atomic.Bool)}
			mu.Lock()
			watches[watchID] = sw
			mu.Unlock()
			// release frees the watch's ID once forwarding is over. The
			// forwarder runs it inside the same send unit as the watch's
			// last response (sendUnit), so a create reusing the ID --
			// refused as a duplicate until then -- is answered after it.
			id := watchID
			release := func() {
				mu.Lock()
				if cur, ok := watches[id]; ok && cur.w == w {
					delete(watches, id)
				}
				mu.Unlock()
			}

			if sendErr := stream.Send(&pb.WatchResponse{
				Header:  responseHeader(s.clusterID, s.memberID, created, 0),
				WatchId: watchID,
				Created: true,
			}); sendErr != nil {
				return sendErr
			}

			// Start goroutine to forward events.
			go func() {
				defer stop()
				s.forwardEvents(stream, watchID, w, sw.cancelled, release, fail)
			}()
			if cr.ProgressNotify {
				s.liveNotifiers.Add(1)
				go s.notifyProgress(wctx, w)
			}

		case *pb.WatchRequest_CancelRequest:
			cancelID := uv.CancelRequest.WatchId
			rev, revErr := s.currentRevision(ctx)
			if revErr != nil {
				return revErr
			}
			// The Canceled response, the end of the watch's forwarding and
			// the release of its ID are one send unit: the forwarder checks
			// cancelled inside its own units, so none of its events follows
			// the Canceled response, and a create reusing the ID is
			// answered after it.
			mu.Lock()
			sw, ok := watches[cancelID]
			mu.Unlock()
			if sendErr := sendUnit(stream, func() bool {
				if ok {
					sw.cancelled.Store(true)
					mu.Lock()
					if cur, held := watches[cancelID]; held && cur.w == sw.w {
						delete(watches, cancelID)
					}
					mu.Unlock()
				}
				return true
			}, &pb.WatchResponse{
				Header:   responseHeader(s.clusterID, s.memberID, rev, 0),
				WatchId:  cancelID,
				Canceled: true,
			}); sendErr != nil {
				return sendErr
			}
			if ok {
				sw.end()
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
	// A revision stream: each live revision travels as one response (split
	// only by fragment), and a snapshot recovery cancels the watch, as etcd
	// cancels its watches on a restore -- its progress responses vouch for
	// every revision below them.
	ctx = watchmode.RevisionStream(ctx)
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
// the header of its watch responses. A listener with no MVCC service has no
// revision to report and answers Unavailable, as Maintenance.Status does,
// never revision 0. A failed read is returned, never answered as revision 0:
// the stream ends with it.
func (s *watchServer) currentRevision(ctx context.Context) (int64, error) {
	if s.mvccSvc == nil {
		return 0, errNoRevisionSource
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

// forwardEvents reads from a qrdb Watcher and sends etcd WatchResponses
// on the stream. A revision's fragments are held until its last one and sent
// as one unit (sendUnit), so no other watch's response lands between them on
// a shared stream, and a sequence the watcher's channel closes in the middle
// of -- an overflow dropped a part -- is never sent. A watch that ends for a
// reason -- the compaction floor outrunning its replay, an overflowed
// consumer -- is cancelled on the stream so the client learns it ended: with
// the floor as CompactRevision for a compaction, else with the reason. A
// watch the client cancelled (cancelled set) is sent no further event and
// ends with a plain Canceled response. A watch closed by the stream ending
// sends nothing here.
//
// Every exit closes the watcher, so none outlives its forwarder, and runs
// release, which frees the watch's ID, in the send unit of the watch's last
// response. A send that fails, or a Canceled header revision that cannot be
// read, is handed to the stream's owner through fail, which ends the stream
// with it. cancelled nil is a watch the client never cancels.
func (s *watchServer) forwardEvents(stream pb.Watch_WatchServer, id int64, watcher watch.Watcher, cancelled *atomic.Bool, release func(), fail func(error)) {
	if cancelled == nil {
		cancelled = new(atomic.Bool)
	}
	// The client's cancel is read inside each send unit: the request loop
	// sets cancelled inside the unit of its Canceled response, so no event
	// unit follows that response.
	notCancelled := func() bool { return !cancelled.Load() }
	var sendErr error
	var unit []*pb.WatchResponse // a revision's fragments, until its last
	for resp := range watcher.Events() {
		// The hub's Created response opens a replay; etcd's created
		// response was already sent when the watch was opened, and a
		// second, eventless one reads to a client as a progress notify.
		if resp.Created || cancelled.Load() {
			continue
		}
		unit = append(unit, &pb.WatchResponse{
			Header:   responseHeader(s.clusterID, s.memberID, resp.Revision, 0),
			WatchId:  id,
			Events:   etcdEvents(resp.Events),
			Fragment: resp.Fragment,
		})
		if resp.Fragment {
			continue
		}
		if sendErr = sendUnit(stream, notCancelled, unit...); sendErr != nil {
			break
		}
		unit = nil
	}
	_ = watcher.Close()
	if sendErr != nil {
		release()
		fail(sendErr)
		return
	}
	err := watcher.Err()
	if err == nil || cancelled.Load() {
		// Closed by the stream ending, or cancelled by the client, whose
		// Canceled response the request loop sent.
		release()
		return
	}
	rev, revErr := s.currentRevision(stream.Context())
	if revErr != nil {
		release()
		fail(revErr)
		return
	}
	final, ok := compactedResponse(s.clusterID, s.memberID, rev, id, err)
	if !ok {
		final = &pb.WatchResponse{
			Header:       responseHeader(s.clusterID, s.memberID, rev, 0),
			WatchId:      id,
			Canceled:     true,
			CancelReason: err.Error(),
		}
	}
	// The ID is freed inside the unit of the watch's last response; a
	// client cancel that won the race already answered and freed it.
	if sendErr := sendUnit(stream, func() bool {
		release()
		return !cancelled.Load()
	}, final); sendErr != nil {
		fail(sendErr)
	}
}

// etcdEvents converts a qrdb response's events to etcd's.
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
