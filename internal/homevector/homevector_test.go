// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package homevector

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	testMarker     = "homevectormarker"
	testPassphrase = "homevector-test-passphrase"
)

// testBarrier returns an unsealed barrier with a key of its own.
func testBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(testPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "homevector-root", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, seal.MustCredentials(ctx, []byte(testPassphrase))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

// testConfig returns the configuration of a store on disk under b.
func testConfig(t *testing.T, b *seal.StorageBarrier) Config {
	t.Helper()
	log, err := logger.NewWithHandler(slog.DiscardHandler, logger.LogConfig{})
	if err != nil {
		t.Fatalf("NewWithHandler: %v", err)
	}
	return Config{Dir: filepath.Join(t.TempDir(), "vector"), Barrier: b, Logger: logger.NewAdapter(log)}
}

// newStore returns the store cfg describes, closed with the test.
func newStore(t *testing.T, cfg Config) *Store {
	t.Helper()
	s := New(cfg)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// mustOpen opens s.
func mustOpen(t *testing.T, s *Store) service.VectorServicer {
	t.Helper()
	svc, err := s.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return svc
}

// fill creates the namespace docs with n vectors, the marker in each one's
// metadata.
func fill(t *testing.T, svc service.VectorServicer, n uint64) {
	t.Helper()
	ctx := context.Background()
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	for id := uint64(1); id <= n; id++ {
		if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{
			Namespace: "docs", ID: id, Vector: []float32{float32(id), 1}, Metadata: map[string]any{"note": testMarker},
		}); err != nil {
			t.Fatalf("UpsertVector: %v", err)
		}
	}
}

// has reports whether svc serves the first vector fill stored.
func has(svc service.VectorServicer) error {
	_, err := svc.GetVector(context.Background(), &service.GetVectorRequest{Namespace: "docs", ID: 1})
	return err
}

// TestStore_OpensOnFirstUse: a store nothing has used makes no directory. A
// used one is encrypted on disk and serves the same vectors when opened
// again.
func TestStore_OpensOnFirstUse(t *testing.T) {
	cfg := testConfig(t, testBarrier(t))
	idle := newStore(t, cfg)
	if err := idle.Close(); err != nil {
		t.Fatalf("Close of an unused store: %v", err)
	}
	if _, err := os.Stat(cfg.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an unused store left %s: %v", cfg.Dir, err)
	}

	s := newStore(t, cfg)
	svc := mustOpen(t, s)
	fill(t, svc, 1)
	if again := mustOpen(t, s); again != svc {
		t.Error("the second Open returned another service")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if _, err := s.Open(); !errors.Is(err, ErrClosed) || !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Errorf("Open after Close = %v; want ErrClosed, a homecoord.ErrHomeUnavailable", err)
	}
	if err := filepath.WalkDir(cfg.Dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if bytes.Contains(data, []byte(testMarker)) {
			t.Errorf("%s holds a vector's metadata in plaintext", path)
		}
		return err
	}); err != nil {
		t.Fatalf("walk: %v", err)
	}
	if err := has(mustOpen(t, newStore(t, cfg))); err != nil {
		t.Errorf("GetVector after the reopen: %v", err)
	}
}

// TestStore_SealedRefuses: a sealed tenant's store refuses, open before or
// not, and so does one with no barrier.
func TestStore_SealedRefuses(t *testing.T) {
	b := testBarrier(t)
	opened, unopened := newStore(t, testConfig(t, b)), newStore(t, testConfig(t, b))
	mustOpen(t, opened)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for name, s := range map[string]*Store{
		"opened": opened, "unopened": unopened, "no barrier": newStore(t, testConfig(t, nil)),
	} {
		if _, err := s.Open(); !errors.Is(err, seal.ErrSealed) {
			t.Errorf("%s: Open = %v; want seal.ErrSealed", name, err)
		}
	}
}

// TestStore_OpenFailures: a directory that cannot be made and a service that
// cannot be built are reported, and neither store is left open.
func TestStore_OpenFailures(t *testing.T) {
	b := testBarrier(t)
	blocked := testConfig(t, b)
	if err := os.WriteFile(blocked.Dir, nil, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := newStore(t, blocked).Open(); err == nil {
		t.Error("Open over a regular file succeeded")
	}

	other := testConfig(t, b)
	s := newStore(t, other)
	fill(t, mustOpen(t, s), 1)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	other.Barrier = testBarrier(t)
	if _, err := newStore(t, other).Open(); err == nil {
		t.Error("Open under another tenant's key succeeded")
	}
}

// TestStore_Memory: a memory home's files outlive its store and are dropped
// only when the tenant's key does not open them.
func TestStore_Memory(t *testing.T) {
	cfg := testConfig(t, testBarrier(t))
	cfg.Memory = &Memory{}
	first := newStore(t, cfg)
	fill(t, mustOpen(t, first), 1)
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(cfg.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a memory store left %s on disk: %v", cfg.Dir, err)
	}
	second := newStore(t, cfg)
	if err := has(mustOpen(t, second)); err != nil {
		t.Errorf("GetVector after the reopen: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	cfg.Barrier = testBarrier(t)
	list, err := mustOpen(t, newStore(t, cfg)).ListNamespaces(context.Background(), &service.ListNamespacesRequest{Limit: 10})
	if err != nil || len(list.Namespaces) != 0 {
		t.Errorf("namespaces under a new key = %+v, %v; want none", list, err)
	}
}

// TestStore_SharedCache: a store given caches reads through them and leaves
// them open when it closes.
func TestStore_SharedCache(t *testing.T) {
	shared := pebble.NewCache(1 << 20)
	defer shared.Unref()
	cfg := testConfig(t, testBarrier(t))
	calls := 0
	cfg.Caches = func(o *pebble.Options) {
		calls++
		if o.Cache != nil {
			o.Cache.Unref()
		}
		o.Cache = shared
	}
	for range 2 {
		s := newStore(t, cfg)
		mustOpen(t, s)
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	if calls != 2 {
		t.Errorf("Caches ran %d times; want 2", calls)
	}
}

// TestStore_StopEndsBackgroundJobs: Stop returns only once a running index
// rebuild has ended, and Close then closes the storage with no error.
func TestStore_StopEndsBackgroundJobs(t *testing.T) {
	s := newStore(t, testConfig(t, testBarrier(t)))
	svc := mustOpen(t, s)
	fill(t, svc, 100)
	if _, err := svc.RebuildIndex(context.Background(), &service.RebuildIndexRequest{Namespace: "docs", Async: true}); err != nil {
		t.Fatalf("RebuildIndex: %v", err)
	}
	if err := s.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	var closed *service.VectorServiceClosedError
	if err := has(svc); !errors.As(err, &closed) {
		t.Errorf("GetVector after Stop = %v; want *service.VectorServiceClosedError", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// TestStore_Nil: a home without a store stops and closes one that is nil.
func TestStore_Nil(t *testing.T) {
	var s *Store
	if err := errors.Join(s.Stop(), s.Close()); err != nil {
		t.Errorf("nil Store: %v", err)
	}
}

// failingPolicy is a cluster isolation policy that cannot be read.
type failingPolicy struct{ err error }

func (p failingPolicy) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return "", p.err
}

// TestService_CallsTheOpenStore: every method reaches the open service with
// its request and runs release once, and a home that does not open refuses
// each with its error.
func TestService_CallsTheOpenStore(t *testing.T) {
	ctx := context.Background()
	store := newStore(t, testConfig(t, testBarrier(t)))
	var refusal error
	opens, releases := 0, 0
	svc := NewService(func(context.Context) (service.VectorServicer, func(), error) {
		if refusal != nil {
			return nil, nil, refusal
		}
		opens++
		v, err := store.Open()
		return v, func() { releases++ }, err
	})
	const ns = "docs"
	vec := []float32{1, 1}
	meta := map[string]any{"note": testMarker}
	filter := map[string]any{"note": testMarker}
	var rebuildID, compactID string
	calls := []struct {
		name string
		run  func() error
	}{
		{"CreateNamespace", func() error {
			_, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: ns, Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW"})
			return err
		}},
		{"UpdateNamespace", func() error {
			_, err := svc.UpdateNamespace(ctx, &service.UpdateNamespaceRequest{Namespace: ns, Metadata: meta})
			return err
		}},
		{"ListNamespaces", func() error {
			_, err := svc.ListNamespaces(ctx, &service.ListNamespacesRequest{Limit: 10})
			return err
		}},
		{"GetNamespaceInfo", func() error {
			_, err := svc.GetNamespaceInfo(ctx, &service.GetNamespaceInfoRequest{Namespace: ns})
			return err
		}},
		{"UpsertVector", func() error {
			_, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: ns, ID: 1, Vector: vec, Metadata: meta})
			return err
		}},
		{"BatchUpsert", func() error {
			_, err := svc.BatchUpsert(ctx, &service.BatchUpsertRequest{Namespace: ns, Vectors: []*service.VectorData{{ID: 2, Vector: vec, Metadata: meta}, {ID: 3, Vector: vec}}})
			return err
		}},
		{"GetVector", func() error {
			_, err := svc.GetVector(ctx, &service.GetVectorRequest{Namespace: ns, ID: 1})
			return err
		}},
		{"ListVectors", func() error {
			_, err := svc.ListVectors(ctx, &service.ListVectorsRequest{Namespace: ns, Limit: 10})
			return err
		}},
		{"UpdateMetadata", func() error {
			_, err := svc.UpdateMetadata(ctx, &service.UpdateVectorMetadataRequest{Namespace: ns, ID: 1, Metadata: meta})
			return err
		}},
		{"SearchSimilar", func() error {
			_, err := svc.SearchSimilar(ctx, &service.SearchSimilarRequest{Namespace: ns, QueryVector: vec, K: 1})
			return err
		}},
		{"SearchByMetadata", func() error {
			_, err := svc.SearchByMetadata(ctx, &service.SearchByMetadataRequest{Namespace: ns, Filters: filter, Limit: 1})
			return err
		}},
		{"HybridSearch", func() error {
			_, err := svc.HybridSearch(ctx, &service.HybridSearchRequest{Namespace: ns, QueryVector: vec, MetadataFilter: filter, K: 1})
			return err
		}},
		{"SearchByID", func() error {
			_, err := svc.SearchByID(ctx, &service.SearchByIDRequest{Namespace: ns, ID: 1, K: 1})
			return err
		}},
		{"RebuildIndex", func() error {
			resp, err := svc.RebuildIndex(ctx, &service.RebuildIndexRequest{Namespace: ns, Async: true})
			if err == nil {
				rebuildID = resp.JobID
			}
			return err
		}},
		{"GetRebuildProgress", func() error {
			_, err := svc.GetRebuildProgress(ctx, &service.GetRebuildProgressRequest{JobID: rebuildID})
			return err
		}},
		{"GetIndexStats", func() error {
			_, err := svc.GetIndexStats(ctx, &service.GetIndexStatsRequest{Namespace: ns})
			return err
		}},
		{"CompactNamespace", func() error {
			resp, err := svc.CompactNamespace(ctx, &service.CompactNamespaceRequest{Namespace: ns, Async: true})
			if err == nil {
				compactID = resp.OperationID
			}
			return err
		}},
		{"GetCompactionProgress", func() error {
			_, err := svc.GetCompactionProgress(ctx, &service.GetCompactionProgressRequest{Namespace: ns, OperationID: compactID})
			return err
		}},
		{"DeleteVector", func() error {
			_, err := svc.DeleteVector(ctx, &service.DeleteVectorRequest{Namespace: ns, ID: 1})
			return err
		}},
		{"BatchDeleteVectors", func() error {
			_, err := svc.BatchDeleteVectors(ctx, &service.BatchDeleteVectorsRequest{Namespace: ns, IDs: []uint64{2, 3}})
			return err
		}},
		{"DeleteNamespace", func() error {
			_, err := svc.DeleteNamespace(ctx, &service.DeleteNamespaceRequest{Namespace: ns})
			return err
		}},
	}
	for i, c := range calls {
		if err := c.run(); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		if opens != i+1 || releases != i+1 {
			t.Fatalf("%s: %d opens and %d releases; want %d of each", c.name, opens, releases, i+1)
		}
	}
	refusal = seal.ErrSealed
	for _, c := range calls {
		if err := c.run(); !errors.Is(err, seal.ErrSealed) {
			t.Errorf("%s of a home that does not open = %v; want its refusal", c.name, err)
		}
	}
}

// TestService_IsolationPolicy: the cluster's isolation policy the server
// sets is the one a creation consults, whichever open of the home serves it.
func TestService_IsolationPolicy(t *testing.T) {
	store := newStore(t, testConfig(t, testBarrier(t)))
	svc := NewService(func(context.Context) (service.VectorServicer, func(), error) {
		v, err := store.Open()
		return v, func() {}, err
	})
	unread := errors.New("policy unread")
	svc.SetClusterIsolationPolicyReader(failingPolicy{err: unread})
	_, err := svc.CreateNamespace(context.Background(), &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	})
	if !errors.Is(err, unread) {
		t.Errorf("CreateNamespace = %v; want the policy's error", err)
	}
}

// TestService_LocksExcludeReclaim: a reclamation waits for the writes to its
// namespace, and not for those to another.
func TestService_LocksExcludeReclaim(t *testing.T) {
	svc := NewService(nil)
	first, second := svc.LockVectorNamespaceWrite("a/"), svc.LockVectorNamespaceWrite("a/")
	svc.LockVectorNamespaceReclaim("b/")()
	got := make(chan struct{})
	go func() {
		defer close(got)
		svc.LockVectorNamespaceReclaim("a/")()
	}()
	first()
	select {
	case <-got:
		t.Error("the reclamation ran beside a write")
	case <-time.After(50 * time.Millisecond):
	}
	second()
	<-got
}
