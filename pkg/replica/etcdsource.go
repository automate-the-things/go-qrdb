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

package replica

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// etcdRevisionReadTimeout bounds the revision read EtcdSource makes when a
// stream opens and on each progress response.
const etcdRevisionReadTimeout = 5 * time.Second

// errEtcdStreamClosed is a source stream that ended without a cancel from
// either side: the server closed the watch stream under it.
var errEtcdStreamClosed = errors.New("qrdb/replica: etcd source watch closed")

// EtcdSource is a Source over a remote database's etcd listener: the keys
// under Prefix, read with an etcd client watch. It ships a database from
// another cluster, which a HubSource, needing the source's in-process hub,
// cannot.
//
// The caller dials Client, with TLS and the client certificate the listener
// asks for, and owns it: EtcdSource never dials, reads a credential or
// closes the client. Use it by pointer; it caches the source's revision.
type EtcdSource struct {
	Client *clientv3.Client
	Prefix string

	rev atomic.Int64 // the largest header revision seen
	ids atomic.Int64 // the last WatchID handed out
}

// WatchFrom opens a prefix watch at startRev with progress notifications, and
// refreshes the cached source revision first so lag is known before the first
// event. It speaks the etcd watch RPC directly rather than through the
// client's Watch, which reopens a broken stream itself from the revision
// after the last event it delivered: when the source splits one revision
// over several responses, that resume skips the rest of the revision. Here a
// broken stream ends the source stream instead (Canceled, with the error),
// and Shipper reopens it from its persisted position, the revision before
// the last one it started applying.
//
// The returned Watcher maps the responses to the hub's: an eventless response
// is a Progress watermark, a compaction past startRev ends the stream with a
// *watch.CompactedError (Shipper.Run reports ErrResyncRequired), and a cancel
// or a broken stream ends it with the reason. A response the listener
// fragments reaches the stream whole.
func (s *EtcdSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	if err := s.refresh(ctx); err != nil {
		return nil, err
	}
	wctx, cancel := context.WithCancel(ctx)
	stream, err := etcdserverpb.NewWatchClient(s.Client.ActiveConnection()).Watch(wctx)
	if err != nil {
		cancel()
		return nil, err
	}
	req := &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{
			Key:            []byte(s.Prefix),
			RangeEnd:       []byte(clientv3.GetPrefixRangeEnd(s.Prefix)),
			StartRevision:  startRev,
			ProgressNotify: true,
			Fragment:       true,
		},
	}}
	if err := stream.Send(req); err != nil {
		cancel()
		return nil, err
	}
	w := &etcdWatcher{
		src:    s,
		id:     s.ids.Add(1),
		ctx:    wctx,
		cancel: cancel,
		stream: stream,
		out:    make(chan watch.WatchResponse, 16),
		done:   make(chan struct{}),
	}
	go w.run()
	return w, nil
}

// CurrentRevision is the largest source revision seen: on a watch response
// or a revision read. It never reads the network.
func (s *EtcdSource) CurrentRevision() int64 {
	return s.rev.Load()
}

// seen raises the cached revision to rev.
func (s *EtcdSource) seen(rev int64) {
	for {
		cur := s.rev.Load()
		if rev <= cur || s.rev.CompareAndSwap(cur, rev) {
			return
		}
	}
}

// RefreshRevision reads the source's current revision into the cache
// CurrentRevision answers from: the Shipper's poll calls it, so lag is
// measured against the source even while the stream delivers nothing.
func (s *EtcdSource) RefreshRevision(ctx context.Context) error {
	return s.refresh(ctx)
}

// refresh reads the source's current revision: a keys-only Get of at most
// one key under Prefix, whose header carries the store revision.
func (s *EtcdSource) refresh(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, etcdRevisionReadTimeout)
	defer cancel()
	resp, err := s.Client.Get(rctx, s.Prefix, clientv3.WithPrefix(), clientv3.WithLimit(1), clientv3.WithKeysOnly())
	if err != nil {
		return err
	}
	s.seen(resp.Header.Revision)
	return nil
}

// etcdWatcher is the watch.Watcher over one etcd watch stream.
type etcdWatcher struct {
	src    *EtcdSource
	id     int64
	ctx    context.Context
	cancel context.CancelFunc
	stream etcdserverpb.Watch_WatchClient
	out    chan watch.WatchResponse
	done   chan struct{} // closed when run returns

	mu  sync.Mutex
	err error
}

func (w *etcdWatcher) Events() <-chan watch.WatchResponse { return w.out }

func (w *etcdWatcher) WatchID() int64 { return w.id }

// Close cancels the watch and waits for its goroutine, draining what it had
// not delivered: once Close returns nothing of the watch runs.
func (w *etcdWatcher) Close() error {
	w.cancel()
	drain(w.out)
	<-w.done
	return nil
}

// Err is why the stream ended; nil while it runs and after a Close or a
// cancel of the caller's context.
func (w *etcdWatcher) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

func (w *etcdWatcher) setErr(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		w.err = err
	}
}

// run maps the stream's responses until it ends. A receive error while the
// watch is live ends the source stream with that error; the stream itself is
// never reopened here.
func (w *etcdWatcher) run() {
	defer close(w.done)
	defer close(w.out)
	defer w.cancel()
	var pending *etcdserverpb.WatchResponse
	for {
		wr, err := w.stream.Recv()
		if err != nil {
			if w.ctx.Err() == nil {
				if errors.Is(err, io.EOF) {
					err = errEtcdStreamClosed
				}
				w.setErr(err)
				w.send(watch.WatchResponse{WatchID: w.id, Canceled: true, CancelReason: err.Error()})
			}
			return
		}
		if pending != nil {
			pending.Events = append(pending.Events, wr.Events...)
			pending.Fragment = wr.Fragment
			wr = pending
			pending = nil
		}
		if wr.Fragment {
			pending = wr
			continue
		}
		resp, end := w.mapResponse(wr)
		if !w.send(resp) || end {
			return
		}
	}
}

// mapResponse maps one whole response to the hub's shape, and reports
// whether it ends the stream.
func (w *etcdWatcher) mapResponse(wr *etcdserverpb.WatchResponse) (watch.WatchResponse, bool) {
	var rev int64
	if wr.Header != nil {
		rev = wr.Header.Revision
	}
	resp := watch.WatchResponse{WatchID: w.id, Revision: rev}
	switch {
	case wr.CompactRevision > 0:
		w.setErr(&watch.CompactedError{CompactRevision: wr.CompactRevision})
		resp.CompactRevision = wr.CompactRevision
		resp.Canceled = true
		return resp, true
	case wr.Canceled:
		err := errEtcdStreamClosed
		if wr.CancelReason != "" {
			err = errors.New(wr.CancelReason)
		}
		w.setErr(err)
		resp.Canceled = true
		resp.CancelReason = err.Error()
		return resp, true
	case wr.Created:
		w.src.seen(rev)
		resp.Created = true
		return resp, false
	case len(wr.Events) == 0 && rev != 0:
		w.src.seen(rev)
		// A failed read leaves the cached revision as the header set it;
		// the next progress or event raises it.
		_ = w.src.refresh(w.ctx)
		resp.Progress = true
		return resp, false
	}
	resp.Events = make([]*watch.Event, 0, len(wr.Events))
	for _, ev := range wr.Events {
		out := &watch.Event{Type: watch.EventPut, Kv: kvFromEtcd(ev.Kv)}
		if ev.Type == mvccpb.DELETE {
			out.Type = watch.EventDelete
		}
		if ev.Kv != nil && ev.Kv.ModRevision > resp.Revision {
			resp.Revision = ev.Kv.ModRevision
		}
		resp.Events = append(resp.Events, out)
	}
	w.src.seen(resp.Revision)
	return resp, false
}

// send delivers resp unless the watch is cancelled first.
func (w *etcdWatcher) send(resp watch.WatchResponse) bool {
	select {
	case w.out <- resp:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// drain reads ch until it closes.
func drain[T any](ch <-chan T) {
	for v := range ch {
		_ = v
	}
}

// kvFromEtcd maps an etcd key-value to the hub's.
func kvFromEtcd(e *mvccpb.KeyValue) *kv.KeyValue {
	if e == nil {
		return nil
	}
	return &kv.KeyValue{
		Key:            e.Key,
		Value:          e.Value,
		CreateRevision: e.CreateRevision,
		ModRevision:    e.ModRevision,
		Version:        e.Version,
		LeaseID:        e.Lease,
	}
}
