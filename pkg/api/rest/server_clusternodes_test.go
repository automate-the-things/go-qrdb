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

// TestWithClusterNodeService_Routes: the two node-to-node requests reach their
// handlers, are answered in the sealed window too, and are not served without
// the service.
func TestWithClusterNodeService_Routes(t *testing.T) {
	t.Parallel()
	answer := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
	}
	with := NewServer(nil, nil, "127.0.0.1:0",
		WithClusterNodeService(answer(http.StatusAccepted), answer(http.StatusTeapot)))
	without := NewServer(nil, nil, "127.0.0.1:0")

	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/v1/cluster/formation", http.StatusAccepted},
		{http.MethodPost, "/v1/cluster/introduction", http.StatusTeapot},
	} {
		dispatch := func(s *Server) int {
			w := httptest.NewRecorder()
			s.dispatch(w, httptest.NewRequest(tc.method, tc.path, nil))
			return w.Code
		}
		if got := dispatch(with); got != tc.want {
			t.Errorf("%s %s = %d, want its handler's %d", tc.method, tc.path, got, tc.want)
		}
		if got := dispatch(without); got != http.StatusNotFound {
			t.Errorf("%s %s without the service = %d, want 404", tc.method, tc.path, got)
		}
		if !requestInAllowlist(httptest.NewRequest(tc.method, tc.path, nil), SealedWindowAllowlist) {
			t.Errorf("%s %s is not served in the sealed window", tc.method, tc.path)
		}
	}
}
