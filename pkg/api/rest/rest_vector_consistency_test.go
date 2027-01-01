// Copyright (c) 2026 Jeremy Hahn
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

//go:build !integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Vector Get with valid consistency level
// ---------------------------------------------------------------------------

func TestHandleVectorGet_WithConsistency_Success(t *testing.T) {
	var captured *service.GetVectorRequest
	vecSvc := &mockVectorService{
		getVectorFn: func(_ context.Context, req *service.GetVectorRequest) (*service.GetVectorResponse, error) {
			captured = req
			return &service.GetVectorResponse{
				ID:     req.ID,
				Vector: []float32{1.0, 2.0},
				Found:  true,
			}, nil
		},
	}
	srv := newVectorServer(vecSvc)

	req := httptest.NewRequest(http.MethodGet, "/vector/get?namespace=ns&id=1&consistency=2", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	if captured == nil {
		t.Fatal("GetVector was not called")
	}
	if captured.Consistency != 2 {
		t.Fatalf("consistency = %d, want 2", captured.Consistency)
	}
}

func TestHandleVectorGet_InvalidConsistency_NonNumeric(t *testing.T) {
	srv := newVectorServer(&mockVectorService{})

	req := httptest.NewRequest(http.MethodGet, "/vector/get?namespace=ns&id=1&consistency=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}
