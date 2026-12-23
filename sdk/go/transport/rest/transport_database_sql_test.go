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
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestRESTUpdateDatabaseSQL_SendsTheDocumentedRequest(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool {
		return r.Method == http.MethodPatch && r.URL.Path == "/v1/databases/shop/sql"
	}, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			SQL *transport.DatabaseSQLConfig `json:"sql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.SQL == nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		writeJSON(w, &transport.DatabaseInfo{Name: "shop", SQL: body.SQL})
	})

	info, err := rt.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{
		Name: "shop", SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL: %v", err)
	}
	if info.SQL == nil || info.SQL.Concurrency != "pessimistic" {
		t.Fatalf("SQL = %+v, want pessimistic", info.SQL)
	}
}

func TestRESTUpdateDatabaseSQL_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	var closed *transport.ClosedError
	if _, err := rt.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{Name: "shop"}); !errors.As(err, &closed) {
		t.Fatalf("closed transport = %v, want *ClosedError", err)
	}
}
