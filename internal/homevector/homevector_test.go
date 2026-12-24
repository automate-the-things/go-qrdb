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
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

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

// TestStore_OpenFailures: a directory that cannot be made is reported.
func TestStore_OpenFailures(t *testing.T) {
	b := testBarrier(t)
	blocked := testConfig(t, b)
	if err := os.WriteFile(blocked.Dir, nil, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := newStore(t, blocked).Open(); err == nil {
		t.Error("Open over a regular file succeeded")
	}
}

// TestStore_MemoryReopens: a memory store opens again under its key, and
// under a new one, and leaves nothing on disk.
func TestStore_MemoryReopens(t *testing.T) {
	cfg := testConfig(t, testBarrier(t))
	cfg.Memory = &Memory{}
	for range 2 {
		s := newStore(t, cfg)
		mustOpen(t, s)
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	cfg.Barrier = testBarrier(t)
	mustOpen(t, newStore(t, cfg))
	if _, err := os.Stat(cfg.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a memory store left %s on disk: %v", cfg.Dir, err)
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

// serviceCall is one method of a Service, called with a valid request.
type serviceCall struct {
	name string
	run  func() error
}

// serviceCalls returns a call of every method of svc, in an order in which
// each finds what it needs.
func serviceCalls(svc *Service) []serviceCall {
	ctx := context.Background()
	const ns = "docs"
	vec := []float32{1, 1}
	meta := map[string]any{"note": testMarker}
	filter := map[string]any{"note": testMarker}
	var rebuildID, compactID string
	return []serviceCall{{"CreateNamespace", func() error {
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
}

// TestService_RefusesWhenTheHomeDoes: a home that does not open refuses every
// method with its error.
func TestService_RefusesWhenTheHomeDoes(t *testing.T) {
	svc := NewService(func(context.Context) (service.VectorServicer, func(), error) {
		return nil, nil, seal.ErrSealed
	})
	for _, c := range serviceCalls(svc) {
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
