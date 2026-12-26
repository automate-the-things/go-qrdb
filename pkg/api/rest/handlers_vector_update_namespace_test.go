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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// These tests use newVectorServer and mockVectorService
// (rest_vector_test.go, !integration), so they share its build tag.

func TestHandleVectorUpdateNamespace_Success(t *testing.T) {
	var got *service.UpdateNamespaceRequest
	srv := newVectorServer(&mockVectorService{
		updateNamespaceFn: func(_ context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
			got = req
			return &service.UpdateNamespaceResponse{Namespace: req.Namespace, RequiresRebuild: true, Timestamp: 1000, Success: true}, nil
		},
	})
	body := `{"namespace":"test-ns","dimension":8,"index_config":{"m":"16"},"metadata":{"owner":"alice"}}`
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)

	var resp vectorUpdateNamespaceResponse
	decodeJSON(t, rec, &resp)
	if !resp.Success || !resp.RequiresRebuild || resp.Namespace != "test-ns" || resp.Timestamp != 1000 {
		t.Fatalf("response = %+v, want success, rebuild, test-ns, 1000", resp)
	}
	if got == nil || got.Namespace != "test-ns" {
		t.Fatalf("service got %+v, want namespace test-ns", got)
	}
}

func TestHandleVectorUpdateNamespace_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader(`{"namespace":"test-ns"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleVectorUpdateNamespace_BadJSON(t *testing.T) {
	srv := newVectorServer(&mockVectorService{})
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader("{bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleVectorUpdateNamespace_ServiceError(t *testing.T) {
	srv := newVectorServer(&mockVectorService{
		updateNamespaceFn: func(context.Context, *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
			return nil, &service.NamespaceNotFoundError{Namespace: "test-ns"}
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader(`{"namespace":"test-ns"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}
