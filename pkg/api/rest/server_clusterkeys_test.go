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
	"net/http"
	"net/http/httptest"
	"testing"
)

// fakeClusterKeyReceiver is a test double for ClusterKeyReceiver that
// records whether each handler was invoked.
type fakeClusterKeyReceiver struct {
	deliveryCalled bool
	nodeKeyCalled  bool
}

func (f *fakeClusterKeyReceiver) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		f.deliveryCalled = true
		w.WriteHeader(http.StatusOK)
	}
}

func (f *fakeClusterKeyReceiver) NodeKeyHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		f.nodeKeyCalled = true
		w.WriteHeader(http.StatusOK)
	}
}

// TestWithClusterKeyReceiver_RoutesRegistered verifies that both
// /v1/cluster/keydelivery (POST) and /v1/cluster/nodekey (GET) are
// registered and dispatch to the receiver's handlers when
// WithClusterKeyReceiver is supplied.
func TestWithClusterKeyReceiver_RoutesRegistered(t *testing.T) {
	t.Parallel()

	rcv := &fakeClusterKeyReceiver{}
	srv := NewServer(nil, nil, "127.0.0.1:0", WithClusterKeyReceiver(rcv))

	t.Run("POST /v1/cluster/keydelivery", func(t *testing.T) {
		t.Parallel()
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/cluster/keydelivery", nil)
		srv.dispatch(rr, req)
		if rr.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", rr.Code)
		}
		if !rcv.deliveryCalled {
			t.Error("Handler() was not called")
		}
	})

	t.Run("GET /v1/cluster/nodekey", func(t *testing.T) {
		t.Parallel()
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/v1/cluster/nodekey", nil)
		srv.dispatch(rr, req)
		if rr.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", rr.Code)
		}
		if !rcv.nodeKeyCalled {
			t.Error("NodeKeyHandler() was not called")
		}
	})
}

// TestWithClusterKeyReceiver_NotRegisteredWhenNil verifies that when no
// ClusterKeyReceiver is supplied the cluster routes return 404.
func TestWithClusterKeyReceiver_NotRegisteredWhenNil(t *testing.T) {
	t.Parallel()

	srv := NewServer(nil, nil, "127.0.0.1:0")

	for _, tc := range []struct {
		name   string
		method string
		path   string
	}{
		{"POST keydelivery", http.MethodPost, "/v1/cluster/keydelivery"},
		{"GET nodekey", http.MethodGet, "/v1/cluster/nodekey"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, nil)
			srv.dispatch(rr, req)
			if rr.Code != http.StatusNotFound {
				t.Errorf("%s %s: expected 404, got %d", tc.method, tc.path, rr.Code)
			}
		})
	}
}

// TestWithClusterKeyReceiver_SealedWindowAllowlist verifies that
// /v1/cluster/ is in the sealed-window allowlist so the receiver can
// operate while the barrier is sealed.
func TestWithClusterKeyReceiver_SealedWindowAllowlist(t *testing.T) {
	t.Parallel()

	reqs := []struct{ method, path string }{
		{http.MethodPost, "/v1/cluster/keydelivery"},
		{http.MethodGet, "/v1/cluster/nodekey"},
	}
	for _, req := range reqs {
		t.Run(req.path, func(t *testing.T) {
			t.Parallel()
			if !requestInAllowlist(httptest.NewRequest(req.method, req.path, nil), SealedWindowAllowlist) {
				t.Errorf("%s %s is not on the SealedWindowAllowlist", req.method, req.path)
			}
		})
	}
}
