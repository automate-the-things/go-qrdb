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
	"crypto/tls"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/api/etcd"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// etcdHost is the data host the real MVCC service calls: a real MVCC state
// machine on an in-memory filesystem, with SyncPropose standing in for the
// Raft round trip. service.AdminHost is embedded so a method the services do
// not call panics instead of answering a plausible zero value.
type etcdHost struct {
	service.AdminHost

	machine *store.MVCCStateMachine

	mu    sync.Mutex
	index uint64
}

func (h *etcdHost) SyncPropose(ctx context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.index++
	results := make([]sm.Result, 1)
	if err := h.machine.Update(ctx, []sm.Entry{{Index: h.index, Cmd: cmd}}, results); err != nil {
		return sm.Result{}, err
	}
	return results[0], nil
}

func (h *etcdHost) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	return h.machine.Lookup(ctx, query)
}

// scopedMVCC is the database's view of the MVCC service, as a namespaced
// view is: Compact compacts the history of the database's keyspace,
// etcdScope, only.
type scopedMVCC struct {
	service.MVCCKVServicer
	prefix string
}

func (m scopedMVCC) Compact(ctx context.Context, revision int64) error {
	return m.MVCCKVServicer.(service.PrefixCompactor).CompactPrefix(ctx, m.prefix, revision)
}

func (m scopedMVCC) KeepsRevisionHistory() bool { return true }

// etcdScope is the one database keyspace the source listener compacts.
const etcdScope = "acme/app/"

// admitAll is the listener's request authorizer: every caller with a client
// certificate from the test CA is admitted.
type admitAll struct{}

func (admitAll) AuthorizeRequest(ctx context.Context, _ permission.Permission) (context.Context, error) {
	return ctx, nil
}

// startEtcdSource serves a real database on an etcd listener at 127.0.0.1:0
// with mutual TLS, and returns a client dialled to it with a client
// certificate: the source cluster a replica ships from.
func startEtcdSource(t *testing.T) *clientv3.Client {
	t.Helper()
	dial, _ := serveEtcdSource(t)
	cli, err := dial()
	if err != nil {
		t.Fatalf("dial etcd listener: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// serveEtcdSource starts the source listener and returns a dial of a fresh
// client to it, with opts added to its gRPC dial, which the caller closes,
// and the source's MVCC service, for writes the etcd wire cannot make.
func serveEtcdSource(t *testing.T, opts ...grpc.DialOption) (func() (*clientv3.Client, error), service.PrefixMover) {
	t.Helper()
	ctx := context.Background()
	hub := watch.NewHub()
	machine := store.NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
	machine.SetWatchHub(hub)
	if _, err := machine.Open(ctx, "/source", make(chan struct{})); err != nil {
		t.Fatalf("open MVCC state machine: %v", err)
	}
	t.Cleanup(func() { _ = machine.Close(ctx) })
	host := &etcdHost{machine: machine}
	mvcc := service.NewMVCCKVService(host, 1)
	mover, ok := mvcc.(service.PrefixMover)
	if !ok {
		t.Fatal("the MVCC service moves no prefix")
	}

	ca := replicaforwardtest.NewCA(t)
	srv := etcd.NewServer("t1", "127.0.0.1:0",
		etcd.WithTLS(tlstest.Rebuild(t, ca.TLS(t, "source-node"))),
		etcd.WithRequestAuthorizer(admitAll{}),
		etcd.WithMVCC(scopedMVCC{MVCCKVServicer: mvcc, prefix: etcdScope}),
		etcd.WithTransaction(service.NewTransactionService(host, 1)),
		etcd.WithWatch(service.NewWatchService(hub)),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("start etcd listener: %v", err)
	}
	t.Cleanup(srv.Stop)

	caller := ca.TLS(t, "")
	return func() (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{
			Endpoints:   []string{srv.Addr()},
			DialTimeout: 5 * time.Second,
			TLS:         &tls.Config{Certificates: caller.Certificates, RootCAs: ca.Pool, MinVersion: tls.VersionTLS13},
			DialOptions: opts,
		})
	}, mover
}

func etcdPut(t *testing.T, cli *clientv3.Client, key, val string) int64 {
	t.Helper()
	resp, err := cli.Put(context.Background(), key, val)
	if err != nil {
		t.Fatalf("Put %s: %v", key, err)
	}
	return resp.Header.Revision
}

func etcdDelete(t *testing.T, cli *clientv3.Client, key string) int64 {
	t.Helper()
	resp, err := cli.Delete(context.Background(), key)
	if err != nil {
		t.Fatalf("Delete %s: %v", key, err)
	}
	return resp.Header.Revision
}

// etcdSnapshot is the source's keys under srcPrefix, read over the wire.
func etcdSnapshot(t *testing.T, cli *clientv3.Client) map[string]string {
	t.Helper()
	resp, err := cli.Get(context.Background(), srcPrefix, clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get %s: %v", srcPrefix, err)
	}
	out := make(map[string]string, len(resp.Kvs))
	for _, e := range resp.Kvs {
		out[string(e.Key)] = string(e.Value)
	}
	return out
}

// startingEtcdSource records the revision each stream starts at.
type startingEtcdSource struct {
	*EtcdSource
	mu     sync.Mutex
	starts []int64
}

func (s *startingEtcdSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	s.mu.Lock()
	s.starts = append(s.starts, startRev)
	s.mu.Unlock()
	return s.EtcdSource.WatchFrom(ctx, startRev)
}

func (s *startingEtcdSource) lastStart() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.starts) == 0 {
		return 0
	}
	return s.starts[len(s.starts)-1]
}

func etcdShipCfg(cli *clientv3.Client, st kvstore.KVStore) Config {
	return Config{
		Source:       &EtcdSource{Client: cli, Prefix: srcPrefix},
		Store:        st,
		SourcePrefix: srcPrefix,
		TargetPrefix: srcPrefix,
		MaxLag:       2 * time.Second,
		PollInterval: 10 * time.Millisecond,
	}
}

func TestEtcdSourceShipsWritesWithinLag(t *testing.T) {
	cli := startEtcdSource(t)
	st := kvstore.NewMemoryKVStore()
	sh, stop := startShipper(t, etcdShipCfg(cli, st))
	defer func() { _ = stop() }()

	const n = 25
	for i := 0; i < n; i++ {
		etcdPut(t, cli, fmt.Sprintf("%sk%02d", srcPrefix, i), fmt.Sprintf("v%d", i))
	}
	etcdPut(t, cli, srcPrefix+"k00", "overwritten")
	last := etcdDelete(t, cli, srcPrefix+"k01")
	waitFor(t, sh, 5*time.Second, "source writes at the replica", func() bool {
		return equalMaps(etcdSnapshot(t, cli), replicaSnapshot(t, st))
	})
	waitFor(t, sh, 5*time.Second, "replica caught up within MaxLag", func() bool {
		s := sh.Status()
		return s.AppliedRevision >= last && s.RevisionLag == 0 && s.WithinBound && s.Streaming
	})
	if _, ok := replicaSnapshot(t, st)[srcPrefix+"k01"]; ok {
		t.Fatal("a source delete did not reach the replica")
	}
}

func TestEtcdSourceRestartResumesWithoutGapOrDuplicate(t *testing.T) {
	cli := startEtcdSource(t)
	st := kvstore.NewMemoryKVStore()
	src := &startingEtcdSource{EtcdSource: &EtcdSource{Client: cli, Prefix: srcPrefix}}
	cfg := etcdShipCfg(cli, st)
	cfg.Source = src

	sh, stop := startShipper(t, cfg)
	var last int64
	for i := 0; i < 10; i++ {
		last = etcdPut(t, cli, fmt.Sprintf("%sa%d", srcPrefix, i), "1")
	}
	// The position persisted is the revision before the last one applied:
	// a live revision may arrive in fragments, so the last is shipped again
	// whole on a restart, which rewrites the same values.
	waitFor(t, sh, 5*time.Second, "first batch applied and its position persisted", func() bool {
		return equalMaps(etcdSnapshot(t, cli), replicaSnapshot(t, st)) && sh.Status().ResumeRevision >= last-1
	})
	if err := stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run after cancel = %v", err)
	}

	// Changes while the shipper is down: an overwrite, a delete, new keys.
	etcdPut(t, cli, srcPrefix+"a0", "2")
	etcdDelete(t, cli, srcPrefix+"a1")
	etcdPut(t, cli, srcPrefix+"b", "new")

	sh2, err := NewShipper(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewShipper after restart: %v", err)
	}
	resume := sh2.Status().ResumeRevision
	if resume < last-1 {
		t.Fatalf("persisted position %d is behind the first batch at %d", resume, last)
	}
	sh2, stop2 := startShipper(t, cfg)
	defer func() { _ = stop2() }()
	waitFor(t, sh2, 5*time.Second, "replica equals source after restart", func() bool {
		return equalMaps(etcdSnapshot(t, cli), replicaSnapshot(t, st))
	})
	if got := src.lastStart(); got != resume+1 {
		t.Fatalf("restarted stream at %d, want the persisted position %d + 1", got, resume)
	}
}

func TestEtcdSourceIdlePositionAdvancesByProgress(t *testing.T) {
	cli := startEtcdSource(t)
	st := kvstore.NewMemoryKVStore()
	inPrefix := etcdPut(t, cli, srcPrefix+"a", "1")
	var last int64
	for i := 0; i < 5; i++ {
		last = etcdPut(t, cli, fmt.Sprintf("/elsewhere/k%d", i), "x")
	}

	cfg := etcdShipCfg(cli, st)
	src := cfg.Source.(*EtcdSource)
	sh, stop := startShipper(t, cfg)
	defer func() { _ = stop() }()
	waitFor(t, sh, 5*time.Second, "position advanced past the out-of-prefix writes", func() bool {
		s := sh.Status()
		return s.ResumeRevision == last && s.RevisionLag == 0
	})
	if src.CurrentRevision() != last {
		t.Fatalf("CurrentRevision = %d, want %d", src.CurrentRevision(), last)
	}
	if got := replicaSnapshot(t, st); len(got) != 1 || got[srcPrefix+"a"] != "1" {
		t.Fatalf("replica = %v, want only the in-prefix write at %d", got, inPrefix)
	}
}

func TestEtcdSourceCompactedPastPositionNeedsResync(t *testing.T) {
	cli := startEtcdSource(t)
	var last int64
	for i := 0; i < 5; i++ {
		last = etcdPut(t, cli, fmt.Sprintf("%sk%d", etcdScope, i), "1")
	}
	if _, err := cli.Compact(context.Background(), last); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	cfg := etcdShipCfg(cli, kvstore.NewMemoryKVStore())
	cfg.Source = &EtcdSource{Client: cli, Prefix: etcdScope}
	cfg.SourcePrefix = etcdScope
	sh, err := NewShipper(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sh.Run(ctx); !errors.Is(err, ErrResyncRequired) {
		t.Fatalf("Run = %v, want ErrResyncRequired", err)
	}
}

func TestEtcdSourcePromoteWhileShipping(t *testing.T) {
	ctx := context.Background()
	cli := startEtcdSource(t)
	st := kvstore.NewMemoryKVStore()
	cfg := etcdShipCfg(cli, st)
	cfg.Epoch = 1
	sh, stop := startShipper(t, cfg)
	var last int64
	for i := 0; i < 5; i++ {
		last = etcdPut(t, cli, fmt.Sprintf("%sk%d", srcPrefix, i), "1")
	}
	waitFor(t, sh, 5*time.Second, "writes applied", func() bool { return sh.Status().AppliedRevision >= last })

	if _, err := sh.Promote(ctx, 2); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	waitFenced(t, sh)
	var fe *FenceError
	if err := stop(); !errors.As(err, &fe) {
		t.Fatalf("Run after promote = %v, want a FenceError", err)
	}
	want := replicaSnapshot(t, st)
	etcdPut(t, cli, srcPrefix+"late", "after promote")
	if err := sh.Replica().Put(ctx, srcPrefix+"local", []byte("v")); err != nil {
		t.Fatalf("Put on promoted replica: %v", err)
	}
	want[srcPrefix+"local"] = "v"
	if got := replicaSnapshot(t, st); !equalMaps(got, want) {
		t.Fatalf("promoted replica = %v, want %v", got, want)
	}
}

func TestEtcdSourceWatcherMapsAndCloses(t *testing.T) {
	cli := startEtcdSource(t)
	src := &EtcdSource{Client: cli, Prefix: srcPrefix}
	etcdPut(t, cli, srcPrefix+"warm", "1") // the client's connection is up
	runtime.GC()
	before := runtime.NumGoroutine()

	w, err := src.WatchFrom(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	put := etcdPut(t, cli, srcPrefix+"p", "v")
	del := etcdDelete(t, cli, srcPrefix+"p")
	var events []*watch.Event
	created := false
	timeout := time.After(5 * time.Second)
	for len(events) < 3 {
		select {
		case r := <-w.Events():
			created = created || r.Created
			events = append(events, r.Events...)
		case <-timeout:
			t.Fatalf("events = %d, want 3", len(events))
		}
	}
	if !created {
		t.Fatal("no Created response before the events")
	}
	if events[1].Type != watch.EventPut || events[1].Kv.ModRevision != put || string(events[1].Kv.Value) != "v" {
		t.Fatalf("put event = %+v", events[1])
	}
	if events[2].Type != watch.EventDelete || events[2].Kv.ModRevision != del {
		t.Fatalf("delete event = %+v", events[2])
	}
	if src.CurrentRevision() < del {
		t.Fatalf("CurrentRevision = %d, want at least %d", src.CurrentRevision(), del)
	}
	if w.WatchID() == 0 {
		t.Fatal("WatchID = 0")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Err(); err != nil {
		t.Fatalf("Err after Close = %v", err)
	}
	if _, open := <-w.Events(); open {
		t.Fatal("Events open after Close")
	}
	waitFor(t, nil, 5*time.Second, "watch goroutines gone after Close", func() bool {
		return runtime.NumGoroutine() <= before
	})
}

func TestEtcdSourceClosedClientEndsStreamWithError(t *testing.T) {
	dialOther, _ := serveEtcdSource(t)
	other, err := dialOther()
	if err != nil {
		t.Fatal(err)
	}
	src := &EtcdSource{Client: other, Prefix: srcPrefix}
	w, err := src.WatchFrom(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	_ = other.Close()
	var lastResp watch.WatchResponse
	timeout := time.After(5 * time.Second)
	for open := true; open; {
		select {
		case r, ok := <-w.Events():
			if ok {
				lastResp = r
			}
			open = ok
		case <-timeout:
			t.Fatal("stream did not end after the client closed")
		}
	}
	if !lastResp.Canceled || w.Err() == nil {
		t.Fatalf("last response %+v, Err %v: want a cancel with an error", lastResp, w.Err())
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestEtcdSourceWatchFromRefusesUnreachableSource(t *testing.T) {
	cli := startEtcdSource(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (&EtcdSource{Client: cli, Prefix: srcPrefix}).WatchFrom(ctx, 1); err == nil {
		t.Fatal("WatchFrom with a cancelled context = nil error")
	}
}

// errCutStream is the receive error cutStream injects: Unavailable, the
// transport error an etcd client watch would reopen the stream after itself.
var errCutStream = status.Error(codes.Unavailable, "test: watch stream cut")

// cutStream fails the receive after the first watch response carrying a
// DELETE event, once: the stream breaks between two responses of one
// revision when the source sends that revision's deletes one per response.
type cutStream struct {
	mu   sync.Mutex
	seen bool // a DELETE response was received
	cut  bool // the injected error was returned
}

func (c *cutStream) intercept(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	cs, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil || method != "/etcdserverpb.Watch/Watch" {
		return cs, err
	}
	return &cutClientStream{ClientStream: cs, c: c}, nil
}

func (c *cutStream) wasCut() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cut
}

type cutClientStream struct {
	grpc.ClientStream
	c *cutStream
}

func (s *cutClientStream) RecvMsg(m any) error {
	s.c.mu.Lock()
	if s.c.seen && !s.c.cut {
		s.c.cut = true
		s.c.mu.Unlock()
		return errCutStream
	}
	s.c.mu.Unlock()
	if err := s.ClientStream.RecvMsg(m); err != nil {
		return err
	}
	if wr, ok := m.(*etcdserverpb.WatchResponse); ok {
		for _, ev := range wr.Events {
			if ev.Type == mvccpb.DELETE {
				s.c.mu.Lock()
				s.c.seen = true
				s.c.mu.Unlock()
				break
			}
		}
	}
	return nil
}

// TestEtcdSourceBrokenStreamResumesMidRevision: a delete of two keys at one
// revision, which the source sends as two responses; the stream breaks
// between them. The source stream ends, the shipper reopens it from its persisted
// position, and the replica ends with neither key.
func TestEtcdSourceBrokenStreamResumesMidRevision(t *testing.T) {
	cut := &cutStream{}
	dial, mvcc := serveEtcdSource(t, grpc.WithChainStreamInterceptor(cut.intercept))
	cli, err := dial()
	if err != nil {
		t.Fatalf("dial etcd listener: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	st := kvstore.NewMemoryKVStore()
	cfg := etcdShipCfg(cli, st)
	cfg.RetryInterval = 20 * time.Millisecond
	sh, stop := startShipper(t, cfg)
	defer func() { _ = stop() }()

	etcdPut(t, cli, srcPrefix+"range/a", "1")
	etcdPut(t, cli, srcPrefix+"range/b", "2")
	waitFor(t, sh, 5*time.Second, "both keys at the replica", func() bool {
		return equalMaps(etcdSnapshot(t, cli), replicaSnapshot(t, st))
	})
	// The etcd listener's DeleteRange deletes key by key, a revision each;
	// a prefix move out of the shipped prefix deletes both at one revision.
	rev, err := mvcc.MovePrefix(context.Background(), &service.MovePrefixRequest{
		Src: srcPrefix + "range/", Dst: "/moved/range/", ExpectedKeys: 2,
	})
	if err != nil {
		t.Fatalf("MovePrefix: %v", err)
	}
	waitFor(t, sh, 5*time.Second, "the stream cut between the two deletes", cut.wasCut)
	waitFor(t, sh, 5*time.Second, "replica holds neither key after the reconnect", func() bool {
		snap := replicaSnapshot(t, st)
		_, a := snap[srcPrefix+"range/a"]
		_, b := snap[srcPrefix+"range/b"]
		return !a && !b && sh.Status().AppliedRevision >= rev
	})
}

// stallingEtcdSource is an EtcdSource whose streams stop delivering once
// stalled, and whose revision samples fail once failing.
type stallingEtcdSource struct {
	*EtcdSource
	stalled atomic.Bool
	failing atomic.Bool
}

var errSampleRefused = errors.New("test: revision sample refused")

func (s *stallingEtcdSource) RefreshRevision(ctx context.Context) error {
	if s.failing.Load() {
		return errSampleRefused
	}
	return s.EtcdSource.RefreshRevision(ctx)
}

func (s *stallingEtcdSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	inner, err := s.EtcdSource.WatchFrom(ctx, startRev)
	if err != nil {
		return nil, err
	}
	w := &stallingWatcher{Watcher: inner, out: make(chan watch.WatchResponse)}
	go func() {
		defer close(w.out)
		for resp := range inner.Events() {
			if s.stalled.Load() {
				<-ctx.Done()
				return
			}
			select {
			case w.out <- resp:
			case <-ctx.Done():
				return
			}
		}
	}()
	return w, nil
}

type stallingWatcher struct {
	watch.Watcher
	out chan watch.WatchResponse
}

func (w *stallingWatcher) Events() <-chan watch.WatchResponse { return w.out }

// TestEtcdSourceStalledStreamShowsLag: once the stream stops delivering, the
// shipper still samples the source's revision, so a write at the source
// shows as lag and WithinBound turns false past MaxLag; a failing sample is
// reported in LastError and, past MaxLag, makes WithinBound false too.
func TestEtcdSourceStalledStreamShowsLag(t *testing.T) {
	cli := startEtcdSource(t)
	st := kvstore.NewMemoryKVStore()
	src := &stallingEtcdSource{EtcdSource: &EtcdSource{Client: cli, Prefix: srcPrefix}}
	cfg := etcdShipCfg(cli, st)
	cfg.Source = src
	cfg.MaxLag = 300 * time.Millisecond
	sh, stop := startShipper(t, cfg)
	defer func() { _ = stop() }()

	caught := etcdPut(t, cli, srcPrefix+"a", "1")
	waitFor(t, sh, 5*time.Second, "replica caught up", func() bool {
		s := sh.Status()
		return s.AppliedRevision >= caught && s.RevisionLag == 0 && s.WithinBound
	})

	src.stalled.Store(true)
	written := etcdPut(t, cli, srcPrefix+"b", "2")
	waitFor(t, sh, 5*time.Second, "the stalled write shows as lag", func() bool {
		s := sh.Status()
		return s.SourceRevision >= written && s.RevisionLag > 0
	})
	waitFor(t, sh, 5*time.Second, "WithinBound false past MaxLag", func() bool {
		s := sh.Status()
		return !s.WithinBound && s.OldestUnappliedAge > cfg.MaxLag
	})
	if _, ok := replicaSnapshot(t, st)[srcPrefix+"b"]; ok {
		t.Fatal("the stalled write reached the replica")
	}

	src.failing.Store(true)
	waitFor(t, sh, 5*time.Second, "the failed sample in LastError", func() bool {
		return strings.Contains(sh.Status().LastError, errSampleRefused.Error())
	})
	src.failing.Store(false)
	waitFor(t, sh, 5*time.Second, "LastError clears once a sample succeeds", func() bool {
		return !strings.Contains(sh.Status().LastError, errSampleRefused.Error())
	})
}

// TestEtcdSourceStaleSampleBreaksBound: a caught-up replica whose source
// revision cannot be sampled for longer than MaxLag is not within bound.
func TestEtcdSourceStaleSampleBreaksBound(t *testing.T) {
	cli := startEtcdSource(t)
	st := kvstore.NewMemoryKVStore()
	src := &stallingEtcdSource{EtcdSource: &EtcdSource{Client: cli, Prefix: srcPrefix}}
	cfg := etcdShipCfg(cli, st)
	cfg.Source = src
	cfg.MaxLag = 300 * time.Millisecond
	sh, stop := startShipper(t, cfg)
	defer func() { _ = stop() }()

	caught := etcdPut(t, cli, srcPrefix+"a", "1")
	waitFor(t, sh, 5*time.Second, "replica caught up", func() bool {
		s := sh.Status()
		return s.AppliedRevision >= caught && s.RevisionLag == 0 && s.WithinBound
	})
	src.failing.Store(true)
	waitFor(t, sh, 5*time.Second, "WithinBound false once the sample is older than MaxLag", func() bool {
		s := sh.Status()
		return !s.WithinBound && s.RevisionLag == 0 && strings.Contains(s.LastError, errSampleRefused.Error())
	})
}
