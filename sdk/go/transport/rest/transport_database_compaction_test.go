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

func TestRESTUpdateDatabaseCompaction_SendsTheDocumentedRequest(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool {
		return r.Method == http.MethodPatch && r.URL.Path == "/v1/databases/events/compaction"
	}, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Compaction *transport.DatabaseCompactionConfig `json:"compaction"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Compaction == nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		writeJSON(w, &transport.DatabaseInfo{Name: "events", Compaction: body.Compaction})
	})

	info, err := rt.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{
		Name: "events", Compaction: &transport.DatabaseCompactionConfig{Mode: "period", RetainPeriod: "24h"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseCompaction: %v", err)
	}
	if info.Compaction == nil || info.Compaction.Mode != "period" || info.Compaction.RetainPeriod != "24h" {
		t.Fatalf("Compaction = %+v", info.Compaction)
	}
}

func TestRESTUpdateDatabaseCompaction_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	var closed *transport.ClosedError
	if _, err := rt.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "events"}); !errors.As(err, &closed) {
		t.Fatalf("closed transport = %v, want *ClosedError", err)
	}
}
