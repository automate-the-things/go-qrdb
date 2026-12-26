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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestHandleListPermissionCatalog_MatchesRegistry(t *testing.T) {
	want, err := transport.PermissionCatalog()
	if err != nil {
		t.Fatalf("PermissionCatalog: %v", err)
	}
	rec := httptest.NewRecorder()
	(&Server{}).handleListPermissionCatalog(rec, httptest.NewRequest(http.MethodGet, "/permissions/catalog", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var got permissionCatalogResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Permissions) != len(want) {
		t.Fatalf("got %d, want %d", len(got.Permissions), len(want))
	}
	for i := range want {
		if got.Permissions[i] != want[i] {
			t.Fatalf("entry %d = %+v, want %+v", i, got.Permissions[i], want[i])
		}
	}
}
