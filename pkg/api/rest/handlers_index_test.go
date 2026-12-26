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

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestHandleIndexList_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/index/list", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleIndexList_Success(t *testing.T) {
	svc := &mockIndexService{
		listIndexesFn: func(_ context.Context) ([]string, error) {
			return []string{"by-name", "by-age"}, nil
		},
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithIndex(svc))
	req := httptest.NewRequest(http.MethodGet, "/index/list", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)

	var resp indexListResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Names) != 2 || resp.Names[0] != "by-name" || resp.Names[1] != "by-age" {
		t.Errorf("names = %v, want [by-name by-age]", resp.Names)
	}
}

func TestHandleIndexList_ServiceError(t *testing.T) {
	svc := &mockIndexService{
		listIndexesFn: func(_ context.Context) ([]string, error) {
			return nil, &service.IndexNotFoundError{Name: "idx"}
		},
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithIndex(svc))
	req := httptest.NewRequest(http.MethodGet, "/index/list", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}
