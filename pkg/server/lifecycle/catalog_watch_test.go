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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// recordingFollower records the records handed to FollowCatalogRecord, as
// tenant/name, and the full passes run.
type recordingFollower struct {
	records chan string
	full    chan struct{}
	recE    error
}

func newRecordingFollower() *recordingFollower {
	return &recordingFollower{records: make(chan string, 8), full: make(chan struct{}, 8)}
}

func (f *recordingFollower) FollowCatalogRecord(_ context.Context, tenantID, name string) error {
	f.records <- tenantID + "/" + name
	return f.recE
}

func (f *recordingFollower) FollowCatalog(context.Context) error {
	f.full <- struct{}{}
	return nil
}

// Every write and delete of a catalog record is handed to
// FollowCatalogRecord by its tenant and name; anything outside the prefix, or
// a key that names no database, is not.
func TestWatchDatabaseCatalog_FollowsEachRecordChange(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w := newChanWatcher()
	ws := &queueWatchService{watchers: []*chanWatcher{w}}
	f := newRecordingFollower()
	f.recE = errors.New("not yet")

	if err := watchDatabaseCatalog(ctx, testWork(t), ws, f, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("watchDatabaseCatalog: %v", err)
	}
	if len(ws.prefixes) != 1 || ws.prefixes[0] != database.CatalogKeyPrefix {
		t.Fatalf("watched %v, want [%s]", ws.prefixes, database.CatalogKeyPrefix)
	}
	receive(t, f.full, "the full pass once the watch is registered")
	w.events <- watch.WatchResponse{Events: []*watch.Event{
		nil,
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("elsewhere/acme/app")}},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix)}},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix + "acme")}},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix + "acme/")}},
		{Type: watch.EventPut},
	}}
	// A failed follow does not stop the watch, and a delete is followed too.
	w.events <- putEvent(database.CatalogKeyPrefix + "acme/app")
	w.events <- watch.WatchResponse{Events: []*watch.Event{
		{Type: watch.EventDelete, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix + "globex/orders")}},
	}}
	if rec := receive(t, f.records, "acme/app"); rec != "acme/app" {
		t.Fatalf("followed %q first, want acme/app", rec)
	}
	if rec := receive(t, f.records, "globex/orders"); rec != "globex/orders" {
		t.Fatalf("followed %q second, want globex/orders", rec)
	}
}

// A watch the hub closes is opened again, after a failed attempt, and a full
// pass covers whatever the gap hid.
func TestWatchDatabaseCatalog_ReestablishesAndCatchesUp(t *testing.T) {
	restore := catalogWatchBackoff
	catalogWatchBackoff = time.Millisecond
	t.Cleanup(func() { catalogWatchBackoff = restore })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	first, second := newChanWatcher(), newChanWatcher()
	ws := &queueWatchService{watchers: []*chanWatcher{first, second}, errs: []error{nil, errors.New("hub not ready")}}
	f := newRecordingFollower()
	if err := watchDatabaseCatalog(ctx, testWork(t), ws, f, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("watchDatabaseCatalog: %v", err)
	}
	receive(t, f.full, "the full pass once the first watch is registered")
	first.end()
	receive(t, f.full, "the full pass after the gap")
	second.events <- putEvent(database.CatalogKeyPrefix + "acme/app")
	if rec := receive(t, f.records, "acme/app on the new watch"); rec != "acme/app" {
		t.Fatalf("followed %q, want acme/app", rec)
	}
}

// A watch that cannot be opened is reported, and nothing is supervised.
func TestWatchDatabaseCatalog_OpenFailure(t *testing.T) {
	ws := &queueWatchService{errs: []error{errors.New("no hub")}}
	err := watchDatabaseCatalog(context.Background(), &nodeWork{}, ws, newRecordingFollower(), slog.New(slog.DiscardHandler))
	var werr *CatalogWatchError
	if !errors.As(err, &werr) {
		t.Fatalf("watchDatabaseCatalog = %v, want *CatalogWatchError", err)
	}
}

// TestStartNodeWatchers_CatalogChangeReachesEtcdObserver drives the real
// path: a node built by BuildServices, whose engine publishes its applies to
// the node's watch hub, runs StartNodeWatchers and StartCatalogWatch. A catalog record updated
// through the node's replicated system KV -- what another node's committed
// update looks like when this node applies it -- reaches the manager's
// EtcdObserver with the new setting, and nothing accesses the database.
func TestStartNodeWatchers_CatalogChangeReachesEtcdObserver(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	n, err := BuildServices(ctx, Infra{Host: host, WatchHub: hub, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	if n.dbManager == nil {
		t.Fatal("BuildServices left the node without its database manager")
	}

	db, err := n.dbManager.Create(database.DatabaseConfig{TenantID: "acme", Name: "app"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	incarnation := db.Incarnation()

	type observed struct {
		tenant, name string
		cfg          *database.EtcdConfig
	}
	seen := make(chan observed, 8)
	n.dbManager.SetEtcdObserver(func(tenantID, name string, cfg *database.EtcdConfig) error {
		seen <- observed{tenantID, name, cfg}
		return nil
	})
	if err := StartNodeWatchers(ctx, n); err != nil {
		t.Fatalf("StartNodeWatchers: %v", err)
	}
	if err := StartCatalogWatch(ctx, n); err != nil {
		t.Fatalf("StartCatalogWatch: %v", err)
	}

	cat, err := database.NewKVCatalog(newKVStoreAdapter(n.KV, n.Index), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	setListenAddr := func(addr string) {
		t.Helper()
		if err := cat.Update(ctx, "acme", "app", incarnation, func(meta *database.DatabaseMeta) error {
			meta.Protocol.Etcd = &database.EtcdConfig{Enabled: true, ListenAddr: addr}
			return nil
		}); err != nil {
			t.Fatalf("catalog Update: %v", err)
		}
	}
	awaitListenAddr := func(addr, what string) {
		t.Helper()
		deadline := time.After(10 * time.Second)
		for {
			select {
			case got := <-seen:
				if got.tenant == "acme" && got.name == "app" && got.cfg != nil && got.cfg.Enabled && got.cfg.ListenAddr == addr {
					return
				}
			case <-deadline:
				t.Fatalf("the EtcdObserver was not told %s", what)
			}
		}
	}

	// The watch's first full pass runs before it consumes, and may itself
	// follow this first change: seeing it proves nothing about the watch.
	// It does prove the pass is done with the record -- the pass reconciled
	// it, or the watch, which consumes only after the pass, delivered it.
	setListenAddr("127.0.0.1:1")
	awaitListenAddr("127.0.0.1:1", "the first setting")
	// So only the watch can deliver this second, distinct change.
	setListenAddr("127.0.0.1:2")
	awaitListenAddr("127.0.0.1:2", "the change made after the pass, which only the watch delivers")
}
