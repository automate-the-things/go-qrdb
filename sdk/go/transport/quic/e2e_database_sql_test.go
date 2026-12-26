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

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestE2E_UpdateDatabaseSQL_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateSQL", func(payload []byte) (uint16, []byte) {
		var req struct {
			Name string                       `json:"name"`
			SQL  *transport.DatabaseSQLConfig `json:"sql"`
		}
		if err := json.Unmarshal(payload, &req); err != nil || req.Name != "shop" || req.SQL == nil {
			return wire.StatusInvalidArgument, nil
		}
		b, _ := json.Marshal(transport.DatabaseInfo{Name: req.Name, SQL: req.SQL})
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{
		Name: "shop", SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL: %v", err)
	}
	if resp.SQL == nil || resp.SQL.Concurrency != "pessimistic" {
		t.Fatalf("SQL = %+v, want pessimistic", resp.SQL)
	}
}

func TestE2E_UpdateDatabaseSQL_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateSQL", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("not json")
	})
	if _, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{Name: "shop"}); err == nil {
		t.Fatal("expected an unmarshal error")
	}
}

func TestE2E_UpdateDatabaseSQL_Closed(t *testing.T) {
	_, tr := startE2EServer(t)
	_ = tr.Close()
	var closed *transport.ClosedError
	if _, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{Name: "shop"}); !errors.As(err, &closed) {
		t.Fatalf("closed transport = %v, want *ClosedError", err)
	}
}
