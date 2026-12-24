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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// POST /v1/databases/{name}/barrier/officers/unenrol removes a holder before
// the database's custody is initialized and answers 204; its slot is free
// for another holder. It refuses a holder never enrolled (404), one of an
// initialized database (409, revoke instead), and a database's N+1th holder
// is refused before it (409).
func TestDatabaseBarrierOfficerUnenrol_REST(t *testing.T) {
	srv := newDBHolderServer(t)
	register := func(h *restDBHolder) int {
		return postJSON(t, srv, "/v1/databases/vault/barrier/officers", transport.OfficerRegisterRequest{Username: h.name, CSRPEM: h.csr}, nil).Code
	}
	alice, bob, carol := newRESTDBHolder(t, "alice"), newRESTDBHolder(t, "bob"), newRESTDBHolder(t, "carol")
	for _, h := range []*restDBHolder{alice, bob} {
		if code := register(h); code != http.StatusOK {
			t.Fatalf("register %s = %d", h.name, code)
		}
	}
	if code := register(carol); code != http.StatusConflict {
		t.Fatalf("a third holder of a 2-of-2 database = %d, want 409", code)
	}

	unenrol := func(username string) int {
		return postJSON(t, srv, "/v1/databases/vault/barrier/officers/unenrol", map[string]string{"username": username}, nil).Code
	}
	if code := unenrol("bob"); code != http.StatusNoContent {
		t.Fatalf("unenrol bob = %d, want 204", code)
	}
	if code := unenrol("bob"); code != http.StatusNotFound {
		t.Fatalf("unenrol bob again = %d, want 404", code)
	}
	if code := register(carol); code != http.StatusOK {
		t.Fatalf("carol takes bob's slot = %d", code)
	}
	if rec := postJSON(t, srv, "/v1/databases/vault/barrier/shamir/initialize", map[string]string{}, nil); rec.Code != http.StatusOK {
		t.Fatalf("initialize = %d: %s", rec.Code, rec.Body.String())
	}
	if code := unenrol("carol"); code != http.StatusConflict {
		t.Fatalf("unenrol after initialization = %d, want 409", code)
	}
	if code := unenrol(""); code != http.StatusBadRequest {
		t.Fatalf("unenrol without a username = %d, want 400", code)
	}
}

// POST /v1/databases with a Shamir M-of-N the seal cannot split is refused
// with 400 before anything is created, on a node with share-holder custody.
func TestCreateDatabase_RefusesAnUnsplittableShamirScheme_REST(t *testing.T) {
	srv := newDBHolderServer(t)
	for _, scheme := range [][2]int{{2, 256}, {1, 3}, {4, 3}} {
		rec := postJSON(t, srv, "/v1/databases", map[string]any{
			"name": "split", "backend": "memory", "dataDir": t.TempDir(),
			"barrier": map[string]any{"enabled": true, "mode": "shamir", "sharesRequired": scheme[0], "sharesTotal": scheme[1]},
		}, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%d-of-%d create = %d: %s", scheme[0], scheme[1], rec.Code, rec.Body.String())
		}
	}
	rec := httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodGet, "/v1/databases/split", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("a refused create left a database: GET = %d", rec.Code)
	}
}
