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
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	clientv3 "go.etcd.io/etcd/client/v3"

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
	cli, err := serveEtcdSource(t)()
	if err != nil {
		t.Fatalf("dial etcd listener: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// serveEtcdSource starts the source listener and returns a dial of a fresh
// client to it, which the caller closes.
func serveEtcdSource(t *testing.T) func() (*clientv3.Client, error) {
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

	ca := replicaforwardtest.NewCA(t)
	srv := etcd.NewServer("t1", "127.0.0.1:0",
		etcd.WithTLS(ca.TLS(t, "source-node")),
		etcd.WithRequestAuthorizer(admitAll{}),
		etcd.WithMVCC(scopedMVCC{MVCCKVServicer: service.NewMVCCKVService(host, 1), prefix: etcdScope}),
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
		})
	}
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
	waitFor(t, 5*time.Second, "source writes at the replica", func() bool {
		return equalMaps(etcdSnapshot(t, cli), replicaSnapshot(t, st))
	})
	waitFor(t, 5*time.Second, "replica caught up within MaxLag", func() bool {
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
	waitFor(t, 5*time.Second, "first batch applied and its position persisted", func() bool {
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
	_, stop2 := startShipper(t, cfg)
	defer func() { _ = stop2() }()
	waitFor(t, 5*time.Second, "replica equals source after restart", func() bool {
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
	waitFor(t, 5*time.Second, "position advanced past the out-of-prefix writes", func() bool {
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
	waitFor(t, 5*time.Second, "writes applied", func() bool { return sh.Status().AppliedRevision >= last })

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
	waitFor(t, 5*time.Second, "watch goroutines gone after Close", func() bool {
		return runtime.NumGoroutine() <= before
	})
}

func TestEtcdSourceClosedClientEndsStreamWithError(t *testing.T) {
	other, err := serveEtcdSource(t)()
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
