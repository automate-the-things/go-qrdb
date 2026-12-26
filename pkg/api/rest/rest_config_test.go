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
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// GET /v1/config/initialized
// ---------------------------------------------------------------------------

func TestConfigHandlers_Initialized_True(t *testing.T) {
	svc := &mockBarrierService{
		statusFn: func(_ context.Context) (*service.BarrierStatusInfo, error) {
			return &service.BarrierStatusInfo{
				Sealed:        false,
				Strategy:      "passphrase",
				InitializedAt: time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC),
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithBarrierService(svc))

	req := httptest.NewRequest(http.MethodGet, "/v1/config/initialized", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp configInitializedResponse
	decodeJSON(t, rec, &resp)

	if !resp.Initialized {
		t.Fatal("expected initialized=true when barrier has InitializedAt set")
	}
}

func TestConfigHandlers_Initialized_False_ZeroTime(t *testing.T) {
	svc := &mockBarrierService{
		statusFn: func(_ context.Context) (*service.BarrierStatusInfo, error) {
			return &service.BarrierStatusInfo{
				Sealed:   true,
				Strategy: "passphrase",
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithBarrierService(svc))

	req := httptest.NewRequest(http.MethodGet, "/v1/config/initialized", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp configInitializedResponse
	decodeJSON(t, rec, &resp)

	if resp.Initialized {
		t.Fatal("expected initialized=false when InitializedAt is zero")
	}
}

func TestConfigHandlers_Initialized_NilBarrierService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/v1/config/initialized", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp configInitializedResponse
	decodeJSON(t, rec, &resp)

	if resp.Initialized {
		t.Fatal("expected initialized=false when barrier service is nil")
	}
}

func TestConfigHandlers_Initialized_ServiceError(t *testing.T) {
	svc := &mockBarrierService{
		statusFn: func(_ context.Context) (*service.BarrierStatusInfo, error) {
			return nil, errors.New("barrier status failed")
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithBarrierService(svc))

	req := httptest.NewRequest(http.MethodGet, "/v1/config/initialized", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp configInitializedResponse
	decodeJSON(t, rec, &resp)

	if resp.Initialized {
		t.Fatal("expected initialized=false when barrier status returns error")
	}
}
