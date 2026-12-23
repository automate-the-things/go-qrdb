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

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// A KV write the state machine refused because the database's drop fence
// stood at its log position -- a write through a node that still resolved a
// database another node dropped -- is 409 with the drop named, like every
// other refusal of a database being dropped, not a 500 "propose failed".
func TestWriteProposeFailure_DroppingIsConflict(t *testing.T) {
	rec := httptest.NewRecorder()
	writeProposeFailure(rec, &database.DroppingError{Name: "orders", TenantID: "acme"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusConflict)
	}
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body: %v", err)
	}
	if body.Error != (&database.DroppingError{Name: "orders", TenantID: "acme"}).Error() {
		t.Fatalf("error = %q, want the drop refusal itself", body.Error)
	}
}
