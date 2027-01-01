//go:build qrdb_vector && !integration

// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package rest

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// pendingIVFPQService returns the real vector service with an ivf_pq namespace
// "pq" that holds eight vectors, fewer than its index trains on.
func pendingIVFPQService(t *testing.T) service.VectorServicer {
	t.Helper()
	log, err := logger.NewWithHandler(slog.DiscardHandler, logger.LogConfig{})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	svc, err := service.NewVectorService(vector.NewMemoryVectorStorage(), logger.NewAdapter(log))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "pq", Dimension: 4, DistanceMetric: "L2", IndexType: "ivf_pq",
		IndexConfig: map[string]string{"num_subvectors": "2"},
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	for id := uint64(1); id <= 8; id++ {
		if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{
			Namespace: "pq", ID: id, Vector: []float32{float32(id), 1, float32(id % 3), 2},
		}); err != nil {
			t.Fatalf("UpsertVector: %v", err)
		}
	}
	return svc
}

// TestHandleVectorRebuildIndex_UsesIndexConfig proves a rebuild uses the index
// parameters of its request and refuses a value out of range by name.
func TestHandleVectorRebuildIndex_UsesIndexConfig(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithVector(pendingIVFPQService(t)))
	post := func(path, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.dispatch(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		return rec
	}
	const search = `{"namespace":"pq","query_vector":[3,1,0,2],"k":1}`

	if rec := post("/vector/search/similar", search); rec.Code == http.StatusOK {
		t.Fatal("search of an untrained index succeeded")
	}
	refused := post("/vector/index/rebuild", `{"namespace":"pq","index_config":{"num_subvectors":"2","num_bits":"9"}}`)
	assertStatus(t, refused, http.StatusBadRequest)
	if !strings.Contains(refused.Body.String(), "num_bits") {
		t.Errorf("refusal = %s, want it to name num_bits", refused.Body)
	}
	assertStatus(t, post("/vector/index/rebuild", `{"namespace":"pq","index_config":{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}}`), http.StatusOK)

	rec := post("/vector/search/similar", search)
	assertStatus(t, rec, http.StatusOK)
	var found vectorSearchSimilarResponse
	decodeJSON(t, rec, &found)
	if len(found.Results) != 1 || found.Results[0].ID != 3 {
		t.Errorf("search after the rebuild = %+v, want vector 3", found.Results)
	}
}

// TestHandleVectorOperations_ReportIndexType proves create, rebuild and each
// search answer with the namespace's index type.
func TestHandleVectorOperations_ReportIndexType(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithVector(pendingIVFPQService(t)))
	const params = `"index_config":{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}`
	for _, call := range []struct{ path, body string }{
		{"/vector/namespace", `{"namespace":"new","dimension":4,"index_type":"ivf_pq",` + params + `}`},
		{"/vector/index/rebuild", `{"namespace":"pq",` + params + `}`},
		{"/vector/search/similar", `{"namespace":"pq","query_vector":[3,1,0,2],"k":1}`},
		{"/vector/search/hybrid", `{"namespace":"pq","query_vector":[3,1,0,2],"k":1}`},
		{"/vector/search/by-id", `{"namespace":"pq","id":3,"k":1}`},
	} {
		rec := httptest.NewRecorder()
		srv.dispatch(rec, httptest.NewRequest(http.MethodPost, call.path, strings.NewReader(call.body)))
		if rec.Code != http.StatusOK && rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"index_type":"IVF_PQ"`) {
			t.Errorf("%s answered %d %s, want index type IVF_PQ", call.path, rec.Code, rec.Body)
		}
	}
}
