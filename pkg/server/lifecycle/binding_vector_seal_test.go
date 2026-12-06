//go:build qrdb_vector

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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestLocalBindingFactory_BarrierTenantSealFailsCachedVectorSearch pins that
// a materialized database's vector service, retained across the seal of its
// tenant barrier, refuses a search its warm in-memory index could answer:
// the cached read goes through the sealed binding store first. The unseal
// restores it.
//
// The file store only: an open pebble store still serves reads (KV and
// vector alike) after its tenant barrier seals, since its seal watch gates
// writes, flushes and opens but not reads; that store-level gap is outside
// the vector service and is tracked on the row.
func TestLocalBindingFactory_BarrierTenantSealFailsCachedVectorSearch(t *testing.T) {
	ctx := context.Background()
	search := &service.SearchSimilarRequest{Namespace: "ns", QueryVector: []float32{1, 0}, K: 2}
	for _, b := range []database.BackendType{database.BackendFile, database.BackendMemory, database.BackendPebble} {
		t.Run(string(b), func(t *testing.T) {
			dir := t.TempDir()
			reg, tb := newRegisteredTenantBarrier(t)
			mgr := newBarrierTenantManager(t, dir, atrest.New(newUnsealedBarrier(t)),
				lifecycle.TenantBarrierEncryptorLookup(func() *seal.BarrierRegistry { return reg }))
			defer func() { _ = mgr.Close() }()
			db, err := mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: "vault", Backend: b})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			vec := materialized(t, db).Vector()
			if vec == nil {
				t.Fatal("the materialized database has no vector service")
			}
			if _, err := vec.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "ns", Dimension: 2, DistanceMetric: "COSINE"}); err != nil {
				t.Fatalf("CreateNamespace: %v", err)
			}
			for id, v := range map[uint64][]float32{1: {1, 0}, 2: {0, 1}} {
				if _, err := vec.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: id, Vector: v}); err != nil {
					t.Fatalf("UpsertVector(%d): %v", id, err)
				}
			}
			assertSearchFindsOne := func(when string) {
				t.Helper()
				resp, err := vec.SearchSimilar(ctx, search)
				if err != nil {
					t.Fatalf("SearchSimilar %s: %v", when, err)
				}
				if len(resp.Results) == 0 || resp.Results[0].ID != 1 {
					t.Fatalf("SearchSimilar %s = %+v, want id 1 first", when, resp.Results)
				}
			}
			assertSearchFindsOne("before the seal")

			if err := tb.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			resp, err := vec.SearchSimilar(ctx, search)
			var sealed *service.BarrierSealedError
			if !errors.As(err, &sealed) {
				t.Fatalf("SearchSimilar on a sealed tenant barrier = %+v, %v; want *service.BarrierSealedError", resp, err)
			}
			if resp != nil && len(resp.Results) != 0 {
				t.Fatalf("a sealed tenant barrier served vector IDs %+v", resp.Results)
			}

			if err := tb.Unseal(ctx, seal.MustCredentials(ctx, []byte("localstore-at-rest-passphrase"))); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			assertSearchFindsOne("after the unseal")
		})
	}
}

// TestLocalBindingFactory_SealBetweenNamespaceReadAndIndexSearch: the vector
// service reads the namespace and then issues a separate VectorSearchQuery,
// which a LocalBackend hands straight to the engine's in-memory index. A
// barrier that seals between the two reads must refuse the second one: the
// engine admits the index answer through the binding store's seal gate, so
// no cached ID or distance is served past the seal (Codex round 9, P1
// mvcc_engine.go:958).
func TestLocalBindingFactory_SealBetweenNamespaceReadAndIndexSearch(t *testing.T) {
	ctx := context.Background()
	query := service.VectorSearchQuery{Namespace: "ns", Query: []float32{1, 0}, K: 2}
	for _, b := range []database.BackendType{database.BackendFile, database.BackendMemory, database.BackendPebble} {
		t.Run(string(b), func(t *testing.T) {
			dir := t.TempDir()
			reg, tb := newRegisteredTenantBarrier(t)
			mgr := newBarrierTenantManager(t, dir, atrest.New(newUnsealedBarrier(t)),
				lifecycle.TenantBarrierEncryptorLookup(func() *seal.BarrierRegistry { return reg }))
			defer func() { _ = mgr.Close() }()
			db, err := mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: "vault", Backend: b})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			m := materialized(t, db)
			vec := m.Vector()
			if _, err := vec.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "ns", Dimension: 2, DistanceMetric: "COSINE"}); err != nil {
				t.Fatalf("CreateNamespace: %v", err)
			}
			if _, err := vec.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: 1, Vector: []float32{1, 0}}); err != nil {
				t.Fatalf("UpsertVector: %v", err)
			}
			host := m.Host()
			// The engine stores the namespace under the service's host name
			// for it; take that name from the engine's own list.
			list, err := host.SyncRead(ctx, m.ShardID(), service.VectorNamespaceListQuery{})
			if err != nil {
				t.Fatalf("VectorNamespaceListQuery: %v", err)
			}
			names, _ := list.([]service.VectorNamespaceAnswer)
			if len(names) != 1 {
				t.Fatalf("VectorNamespaceListQuery = %+v, want one namespace", list)
			}
			query.Namespace = names[0].Namespace
			got, err := host.SyncRead(ctx, m.ShardID(), query)
			if err != nil {
				t.Fatalf("VectorSearchQuery before the seal: %v", err)
			}
			if hits, _ := got.([]service.VectorSearchHit); len(hits) == 0 || hits[0].ID != 1 {
				t.Fatalf("VectorSearchQuery before the seal = %+v, want id 1", got)
			}

			// The barrier seals between the namespace read and the index read.
			if err := tb.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			got, err = host.SyncRead(ctx, m.ShardID(), query)
			if err == nil {
				t.Fatalf("VectorSearchQuery after the seal = %+v, nil; want the seal's refusal", got)
			}
			if hits, _ := got.([]service.VectorSearchHit); len(hits) != 0 {
				t.Fatalf("a sealed binding's index served vector IDs %+v", hits)
			}
		})
	}
}
