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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

func TestDatabaseCompactionTool_UpdateAndClear(t *testing.T) {
	svc := newRealDatabaseService(t)
	ctx := context.Background()

	if _, err := handleDatabaseCreate(svc)(ctx, buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name": "events", "backend": "memory",
	})); err != nil {
		t.Fatalf("create: %v", err)
	}

	handler := handleDatabaseUpdateCompaction(svc)
	result, err := handler(ctx, buildCallToolRequest(t, "qrdb_database_update_compaction", map[string]any{
		"name": "events", "mode": "period", "retainPeriod": "2h",
	}))
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	var info database.DatabaseInfo
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if info.Compaction == nil || info.Compaction.Mode != compaction.Period || info.Compaction.RetainPeriod != "2h" {
		t.Fatalf("updated compaction = %+v", info.Compaction)
	}

	result, err = handler(ctx, buildCallToolRequest(t, "qrdb_database_update_compaction", map[string]any{
		"name": "events", "mode": "revision", "retainRevisions": 3,
	}))
	if err != nil {
		t.Fatalf("update(revision): %v", err)
	}
	info = database.DatabaseInfo{}
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil || info.Compaction.RetainRevisions != 3 {
		t.Fatalf("revision compaction = %+v, %v", info.Compaction, err)
	}

	result, err = handler(ctx, buildCallToolRequest(t, "qrdb_database_update_compaction", map[string]any{"name": "events"}))
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	info = database.DatabaseInfo{}
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil || info.Compaction != nil {
		t.Fatalf("cleared compaction = %+v, %v", info.Compaction, err)
	}
}

func TestDatabaseCompactionTool_Refusals(t *testing.T) {
	svc := newRealDatabaseService(t)
	ctx := context.Background()
	handler := handleDatabaseUpdateCompaction(svc)

	result, err := handler(ctx, buildCallToolRequest(t, "qrdb_database_update_compaction", map[string]any{"mode": "off"}))
	if err != nil || result == nil || !result.IsError {
		t.Fatalf("missing name = %+v, %v; want a tool error result", result, err)
	}
	if _, err := handler(ctx, buildCallToolRequest(t, "qrdb_database_update_compaction", map[string]any{
		"name": "nope", "mode": "revision", "retainRevisions": 1,
	})); err == nil {
		t.Fatal("a missing database took a policy")
	}
	if tool := toolDatabaseUpdateCompaction(); tool.Name != "qrdb_database_update_compaction" {
		t.Fatalf("tool name = %q", tool.Name)
	}
}
