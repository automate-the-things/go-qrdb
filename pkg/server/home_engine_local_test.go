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

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine/homestore"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// homeTestRegistry is a real barrier registry holding ids, each registered
// and initialized (so unsealed) under the system barrier.
func homeTestRegistry(t *testing.T, ids ...string) *seal.BarrierRegistry {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("home-engine-pass"))
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sys, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "sys/root"}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	if err := sys.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	reg, err := seal.NewBarrierRegistry(logger, sys)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	for _, id := range ids {
		if _, err := reg.RegisterTenantDefault(id); err != nil {
			t.Fatalf("RegisterTenantDefault(%s): %v", id, err)
		}
	}
	// Each tenant root key is wrapped under an Argon2id-derived key, so
	// hundreds of tenants initialize in parallel rather than one by one.
	var wg sync.WaitGroup
	errs := make(chan error, len(ids))
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	for _, id := range ids {
		wg.Add(1)
		sem <- struct{}{}
		go func(id string) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
				errs <- fmt.Errorf("InitializeTenant(%s): %w", id, err)
			}
		}(id)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	return reg
}

// dirDataRoot resolves a tenant's data root to <root>/<tenant>.
func dirDataRoot(root string) TenantDataRootFunc {
	return func(_ context.Context, tenantID string) (string, error) {
		return filepath.Join(root, tenantID), nil
	}
}

// newTestHomes builds Pebble homes and vector stores under root.
func newTestHomes(t *testing.T, reg *seal.BarrierRegistry, root string, maxOpen int) (*LocalHomeEngines, *TenantVectors) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	vectors := NewTenantVectors(TenantVectorsConfig{Barriers: reg, DataRoot: dirDataRoot(root), MaxOpen: maxOpen, Logger: log})
	homes, err := NewLocalHomeEngines(LocalHomeEnginesConfig{
		Barriers:    reg,
		DataRoot:    dirDataRoot(root),
		NodeBackend: database.BackendPebble,
		MaxOpen:     maxOpen,
		Vectors:     vectors,
		Logger:      log,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = homes.CloseAll()
		_ = vectors.CloseAll()
	})
	return homes, vectors
}

func tenantCtx(id string) context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{TenantID: id, Subject: "alice"})
}

func mustServices(t *testing.T, homes *LocalHomeEngines, id string) *DatabaseServices {
	t.Helper()
	svcs, err := homes.Services(tenantCtx(id), id)
	if err != nil {
		t.Fatalf("Services(%s): %v", id, err)
	}
	return svcs
}

func TestLocalHomeEngines_FullServiceSet(t *testing.T) {
	reg := homeTestRegistry(t, "acme")
	homes, _ := newTestHomes(t, reg, t.TempDir(), 4)
	ctx := tenantCtx("acme")
	s := mustServices(t, homes, "acme")

	// KV and MVCC.
	if err := s.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	if got, err := s.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("KV.Get = %q, %v", got, err)
	}
	kv, err := s.MVCC.GetRevision(ctx, "k")
	if err != nil || kv == nil || kv.ModRevision == 0 {
		t.Fatalf("MVCC.GetRevision = %+v, %v", kv, err)
	}

	// Watch.
	w, err := s.Watch.Watch(ctx, "w")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if err := s.KV.Put(ctx, "w", []byte("1")); err != nil {
		t.Fatalf("KV.Put w: %v", err)
	}
	waitWatchPut(t, w, "w")
	_ = w.Close()

	// Transaction and batch.
	txr, err := s.Transaction.Execute(ctx,
		[]service.Compare{{Key: []byte("k"), Target: lock.CompareValue, Result: lock.CompareEqual, Value: []byte("v")}},
		[]service.Op{{Type: lock.OpPut, Key: []byte("tx"), Value: []byte("yes")}}, nil)
	if err != nil || !txr.Succeeded {
		t.Fatalf("Transaction.Execute = %+v, %v", txr, err)
	}
	if _, err := s.Batch.Execute(ctx, []service.Op{
		{Type: lock.OpPut, Key: []byte("b1"), Value: []byte("1")},
		{Type: lock.OpPut, Key: []byte("b2"), Value: []byte("2")},
	}); err != nil {
		t.Fatalf("Batch.Execute: %v", err)
	}
	for k, want := range map[string]string{"tx": "yes", "b1": "1", "b2": "2"} {
		if got, err := s.KV.Get(ctx, k); err != nil || string(got) != want {
			t.Fatalf("Get(%s) = %q, %v; want %q", k, got, err, want)
		}
	}

	// Lease grant and expiry: the home's sweeper deletes the bound key.
	l, err := s.Lease.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("Lease.Grant: %v", err)
	}
	if _, err := s.MVCC.PutWithLease(ctx, "leased", []byte("x"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		kv, err := s.MVCC.GetRevision(ctx, "leased")
		if err == nil && kv == nil || err != nil && isNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("leased key still present after expiry: %+v, %v", kv, err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Index.
	if err := s.Index.CreateIndex(ctx, "byName", "name", index.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if err := s.KV.Put(ctx, "u1", []byte(`{"name":"ann"}`)); err != nil {
		t.Fatalf("Put u1: %v", err)
	}
	keys, err := s.Index.Query(ctx, "byName", []byte("ann"))
	if err != nil || len(keys) != 1 || !strings.HasSuffix(string(keys[0]), "u1") {
		t.Fatalf("Index.Query = %q, %v", keys, err)
	}

	// Time series.
	now := time.Now().Truncate(time.Second)
	if err := s.TimeSeries.Write(ctx, "cpu", 0.5, now, map[string]string{"host": "a"}); err != nil {
		t.Fatalf("TimeSeries.Write: %v", err)
	}
	pts, err := s.TimeSeries.Query(ctx, "cpu", now.Add(-time.Minute), now.Add(time.Minute))
	if err != nil || len(pts) != 1 {
		t.Fatalf("TimeSeries.Query = %v, %v", pts, err)
	}

	// Collection.
	if _, err := s.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Name: "users", Database: "db"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ins, err := s.Collection.InsertDocument(ctx, &service.InsertDocumentRequest{Collection: "users", Database: "db", Document: map[string]interface{}{"n": "ann"}})
	if err != nil {
		t.Fatalf("InsertDocument: %v", err)
	}
	doc, err := s.Collection.GetDocument(ctx, &service.GetDocumentRequest{Collection: "users", Database: "db", ID: ins.ID})
	if err != nil || doc.Document["n"] != "ann" {
		t.Fatalf("GetDocument = %+v, %v", doc, err)
	}

	// Sequence and lock, over the home's own services.
	seq := service.NewSequenceService(s.MVCC, s.Transaction)
	first, _, err := seq.Allocate(ctx, "db", "ids", 3)
	if err != nil {
		t.Fatalf("Sequence.Allocate: %v", err)
	}
	if next, _, err := seq.Allocate(ctx, "db", "ids", 1); err != nil || next != first+3 {
		t.Fatalf("Sequence.Allocate = %d, %v; want %d", next, err, first+3)
	}
	locks, err := service.NewLockService(s.Transaction, s.Lease, s.Watch, s.MVCC, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewLockService: %v", err)
	}
	lk, err := locks.Lock(ctx, "lk", "h1", 10*time.Second, false)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	if err := locks.Unlock(ctx, "lk", lk.FencingToken); err != nil {
		t.Fatalf("Unlock: %v", err)
	}

	// Vector, through the tenant's own vector store.
	if _, err := s.Vector.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if _, err := s.Vector.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "emb", ID: 7, Vector: []float32{1, 0}}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	got, err := s.Vector.GetVector(ctx, &service.GetVectorRequest{Namespace: "emb", ID: 7, IncludeVector: true})
	if err != nil || !got.Found || len(got.Vector) != 2 {
		t.Fatalf("GetVector = %+v, %v", got, err)
	}
}

// isNotFound reports a key-not-found read.
func isNotFound(err error) bool {
	var nf *service.KeyNotFoundError
	return errors.As(err, &nf)
}

func waitWatchPut(t *testing.T, w watch.Watcher, key string) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				t.Fatalf("watch on %q closed: %v", key, w.Err())
			}
			for _, ev := range resp.Events {
				if ev.Type == watch.EventPut && ev.Kv != nil && strings.HasSuffix(string(ev.Kv.Key), key) {
					return
				}
			}
		case <-timeout:
			t.Fatalf("no put event on %q", key)
		}
	}
}

func TestLocalHomeEngines_SealedBarrierRefuses(t *testing.T) {
	reg := homeTestRegistry(t, "acme")
	root := t.TempDir()
	homes, _ := newTestHomes(t, reg, root, 4)
	if err := reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := homes.Services(tenantCtx("acme"), "acme"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Services on a sealed barrier: err = %v, want seal.ErrSealed", err)
	}
	var nf *HomeTenantNotFoundError
	if _, err := homes.Services(tenantCtx("ghost"), "ghost"); !errors.As(err, &nf) || !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("Services for an unknown tenant: err = %v, want *HomeTenantNotFoundError", err)
	}
	if entries, _ := os.ReadDir(root); len(entries) != 0 {
		t.Fatalf("a refused open created %d entries under the data root", len(entries))
	}
}

func TestLocalHomeEngines_CloseOnSealReopenOnUnseal(t *testing.T) {
	reg := homeTestRegistry(t, "acme")
	homes, vectors := newTestHomes(t, reg, t.TempDir(), 4)
	ctx := tenantCtx("acme")
	s := mustServices(t, homes, "acme")
	if err := s.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Vector.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatal(err)
	}

	if err := reg.SealTenant("acme"); err != nil {
		t.Fatal(err)
	}
	if err := homes.Close("acme"); err != nil {
		t.Fatalf("Close on seal: %v", err)
	}
	if homes.Started("acme") || vectors.Open("acme") {
		t.Fatal("home or vector store still open after the seal")
	}
	if _, err := homes.Services(ctx, "acme"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Services while sealed: %v, want seal.ErrSealed", err)
	}

	tb, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Barrier().Unseal(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	s = mustServices(t, homes, "acme")
	if got, err := s.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("Get after unseal = %q, %v", got, err)
	}
	if _, err := s.Vector.GetNamespaceInfo(ctx, &service.GetNamespaceInfoRequest{Namespace: "emb"}); err != nil {
		t.Fatalf("GetNamespaceInfo after unseal: %v", err)
	}
}

func TestLocalHomeEngines_ReopenAfterUncleanClose(t *testing.T) {
	reg := homeTestRegistry(t, "acme")
	root := t.TempDir()
	homes, _ := newTestHomes(t, reg, root, 4)
	ctx := tenantCtx("acme")
	s := mustServices(t, homes, "acme")
	const n = 200
	for i := 0; i < n; i++ {
		if err := s.KV.Put(ctx, fmt.Sprintf("k%03d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	// The crash image: the home's files as they are on disk while it is
	// open, never flushed or closed.
	crash := t.TempDir()
	if err := os.CopyFS(filepath.Join(crash, "acme"), os.DirFS(filepath.Join(root, "acme"))); err != nil {
		t.Fatalf("copy crash image: %v", err)
	}
	reopened, _ := newTestHomes(t, reg, crash, 4)
	s = mustServices(t, reopened, "acme")
	for i := 0; i < n; i++ {
		if got, err := s.KV.Get(ctx, fmt.Sprintf("k%03d", i)); err != nil || string(got) != fmt.Sprint(i) {
			t.Fatalf("acknowledged write k%03d after unclean close = %q, %v", i, got, err)
		}
	}
}

func TestLocalHomeEngines_ManyTenantsBounded(t *testing.T) {
	const tenants, maxOpen = 600, 256
	ids := make([]string, tenants)
	for i := range ids {
		ids[i] = fmt.Sprintf("t%03d", i)
	}
	reg := homeTestRegistry(t, ids...)
	baseline := openFDs(t)
	homes, _ := newTestHomes(t, reg, t.TempDir(), maxOpen)
	maxFDs := baseline + maxOpen*int(localengine.HomeFileBudget)

	var wg sync.WaitGroup
	errs := make(chan error, tenants)
	sem := make(chan struct{}, 16)
	for _, id := range ids {
		wg.Add(1)
		sem <- struct{}{}
		go func(id string) {
			defer wg.Done()
			defer func() { <-sem }()
			ctx := tenantCtx(id)
			s, release, err := homes.Acquire(ctx, id)
			if err != nil {
				errs <- fmt.Errorf("Acquire(%s): %w", id, err)
				return
			}
			defer release()
			if err := s.KV.Put(ctx, "owner", []byte(id)); err != nil {
				errs <- fmt.Errorf("Put(%s): %w", id, err)
			}
		}(id)
		if n := homes.OpenCount(); n > maxOpen {
			t.Fatalf("%d homes open, cap %d", n, maxOpen)
		}
		if fds := openFDs(t); fds > maxFDs {
			t.Fatalf("%d descriptors open, budget %d", fds, maxFDs)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n := homes.OpenCount(); n > maxOpen {
		t.Fatalf("%d homes open, cap %d", n, maxOpen)
	}
	// t000 was evicted long ago; it reopens with its data.
	if homes.Started(ids[0]) {
		t.Fatalf("%s still open after %d later tenants", ids[0], tenants-1)
	}
	s := mustServices(t, homes, ids[0])
	if got, err := s.KV.Get(tenantCtx(ids[0]), "owner"); err != nil || string(got) != ids[0] {
		t.Fatalf("evicted home reopened: Get = %q, %v", got, err)
	}
}

// openFDs counts this process's open file descriptors.
func openFDs(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("no /proc/self/fd: %v", err)
	}
	return len(entries)
}

func TestLocalHomeEngines_BusyHomeNotEvicted(t *testing.T) {
	reg := homeTestRegistry(t, "a", "b", "c")
	homes, _ := newTestHomes(t, reg, t.TempDir(), 2)

	sa := mustServices(t, homes, "a")
	w, err := sa.Watch.Watch(tenantCtx("a"), "x")
	if err != nil {
		t.Fatal(err)
	}
	sb := mustServices(t, homes, "b")
	l, err := sb.Lease.Grant(tenantCtx("b"), 60)
	if err != nil {
		t.Fatal(err)
	}

	var exhausted *localengine.HomeEnginesExhaustedError
	if _, err := homes.Services(tenantCtx("c"), "c"); !errors.As(err, &exhausted) || exhausted.MaxOpen != 2 {
		t.Fatalf("open with every home busy: err = %v, want *localengine.HomeEnginesExhaustedError", err)
	}
	if !homes.Started("a") || !homes.Started("b") {
		t.Fatal("a busy home was closed")
	}

	// The watch ends: a is idle and gives way; b keeps its live lease.
	_ = w.Close()
	mustServices(t, homes, "c")
	if homes.Started("a") || !homes.Started("b") {
		t.Fatalf("after a's watch closed: a open %v, b open %v; want a evicted, b kept", homes.Started("a"), homes.Started("b"))
	}
	if err := sb.Lease.Revoke(tenantCtx("b"), l.ID); err != nil {
		t.Fatal(err)
	}
}

func TestLocalHomeEngines_DisjointDataRoots(t *testing.T) {
	reg := homeTestRegistry(t, "a", "b")
	root := t.TempDir()
	homes, _ := newTestHomes(t, reg, root, 4)
	for _, id := range []string{"a", "b"} {
		ctx := tenantCtx(id)
		s := mustServices(t, homes, id)
		if err := s.KV.Put(ctx, "k", []byte(id)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Vector.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := homes.CloseOpen(); err != nil {
		t.Fatal(err)
	}
	if dir := homestore.PebbleConfig(root, nil, nil).WALDir; dir != "" {
		t.Fatalf("a home's WAL directory is %q, want none (inside the home)", dir)
	}
	seen := map[string]int{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) < 3 || (parts[0] != "a" && parts[0] != "b") || (parts[1] != "databases" && parts[1] != "vector") {
			t.Errorf("file outside a tenant's databases/ or vector/: %s", rel)
			return nil
		}
		seen[parts[0]+"/"+parts[1]]++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a/databases", "a/vector", "b/databases", "b/vector"} {
		if seen[k] == 0 {
			t.Errorf("no files under %s", k)
		}
	}
}
