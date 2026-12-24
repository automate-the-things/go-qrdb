//go:build qrdb_vector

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
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// These tests create a vector namespace, whose HNSW index only a build with
// qrdb_vector has.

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

// TestStore_AnotherKeyRefuses: a store on disk does not open under the key of
// another tenant.
func TestStore_AnotherKeyRefuses(t *testing.T) {
	other := testConfig(t, testBarrier(t))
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

// TestService_CallsTheOpenStore: every method reaches the open service with
// its request and runs release once, and a home that does not open refuses
// each with its error.
func TestService_CallsTheOpenStore(t *testing.T) {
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
	calls := serviceCalls(svc)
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
