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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire/dbwiretest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
)

func newRealDatabaseService(t *testing.T) service.DatabaseServicer {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir())
	dbwiretest.ClaimShards(t, mgr)
	t.Cleanup(func() { _ = mgr.Close() })
	return servicetest.NewDatabaseService(t, mgr)
}

func TestDatabaseSQLTools_CreateAndUpdate(t *testing.T) {
	svc := newRealDatabaseService(t)
	ctx := context.Background()

	result, err := handleDatabaseCreate(svc)(ctx, buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name": "shop", "backend": "memory", "sql_concurrency": "pessimistic",
	}))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	var info database.DatabaseInfo
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if info.SQL.EffectiveConcurrency() != database.ConcurrencyPessimistic {
		t.Fatalf("created sql = %+v, want pessimistic", info.SQL)
	}

	result, err = handleDatabaseUpdateSQL(svc)(ctx, buildCallToolRequest(t, "qrdb_database_update_sql", map[string]any{
		"name": "shop", "concurrency": "optimistic",
	}))
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	info = database.DatabaseInfo{}
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if info.SQL == nil || info.SQL.Concurrency != database.ConcurrencyOptimistic {
		t.Fatalf("updated sql = %+v, want optimistic", info.SQL)
	}
}

// An update without a concurrency restores the defaults, as an absent sql
// does on REST, gRPC, QUIC and the Unix socket: there must be a way back to
// "unset" on every transport.
func TestDatabaseSQLTools_UpdateWithoutConcurrencyRestoresDefaults(t *testing.T) {
	svc := newRealDatabaseService(t)
	ctx := context.Background()
	if _, err := handleDatabaseCreate(svc)(ctx, buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name": "shop", "backend": "memory", "sql_concurrency": "pessimistic",
	})); err != nil {
		t.Fatalf("create: %v", err)
	}

	for _, required := range toolDatabaseUpdateSQL().InputSchema.Required {
		if required == "concurrency" {
			t.Fatal("concurrency is still a required argument")
		}
	}

	result, err := handleDatabaseUpdateSQL(svc)(ctx, buildCallToolRequest(t, "qrdb_database_update_sql", map[string]any{
		"name": "shop",
	}))
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if result.IsError {
		t.Fatalf("update without concurrency refused: %s", resultText(t, result))
	}
	var info database.DatabaseInfo
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if info.SQL != nil {
		t.Fatalf("sql = %+v, want the defaults (unset)", info.SQL)
	}
	if got := info.SQL.EffectiveConcurrency(); got != database.ConcurrencyOptimistic {
		t.Fatalf("effective concurrency = %s, want optimistic", got)
	}
}

func TestDatabaseSQLTools_Refusals(t *testing.T) {
	svc := newRealDatabaseService(t)
	ctx := context.Background()
	handler := handleDatabaseUpdateSQL(svc)

	for _, args := range []map[string]any{
		{"concurrency": "pessimistic"},
	} {
		result, err := handler(ctx, buildCallToolRequest(t, "qrdb_database_update_sql", args))
		if err != nil {
			t.Fatalf("handler(%v) error = %v, want a tool-result error", args, err)
		}
		if !result.IsError {
			t.Fatalf("handler(%v) succeeded, want a missing-argument error", args)
		}
	}

	_, err := handler(ctx, buildCallToolRequest(t, "qrdb_database_update_sql", map[string]any{
		"name": "missing", "concurrency": "pessimistic",
	}))
	var notFound *database.NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("missing database = %v, want *database.NotFoundError", err)
	}
	if tool := toolDatabaseUpdateSQL(); tool.Name != "qrdb_database_update_sql" {
		t.Fatalf("tool name = %q", tool.Name)
	}
}
