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

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

func TestHandleDatabaseCompaction_UpdateAndClear(t *testing.T) {
	srv := newSQLConfigQUICServer(t)
	ctx := context.Background()

	create, _ := json.Marshal(map[string]any{"name": "events", "backend": "memory"})
	if _, err := srv.handleDatabaseCreate(ctx, create); err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	update, _ := json.Marshal(map[string]any{"name": "events", "compaction": map[string]any{"mode": "revision", "retainRevisions": 4}})
	resp, err := srv.handleDatabaseUpdateCompaction(ctx, update)
	if err != nil {
		t.Fatalf("handleDatabaseUpdateCompaction: %v", err)
	}
	var info database.DatabaseInfo
	if err := json.Unmarshal(resp, &info); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if info.Compaction == nil || info.Compaction.Mode != compaction.Revision || info.Compaction.RetainRevisions != 4 {
		t.Fatalf("updated compaction = %+v", info.Compaction)
	}

	clear, _ := json.Marshal(map[string]any{"name": "events"})
	resp, err = srv.handleDatabaseUpdateCompaction(ctx, clear)
	if err != nil {
		t.Fatalf("handleDatabaseUpdateCompaction(clear): %v", err)
	}
	info = database.DatabaseInfo{}
	if err := json.Unmarshal(resp, &info); err != nil || info.Compaction != nil {
		t.Fatalf("cleared compaction = %+v, %v", info.Compaction, err)
	}
}

func TestHandleDatabaseCompaction_Refusals(t *testing.T) {
	srv := newSQLConfigQUICServer(t)
	ctx := context.Background()

	if _, err := srv.handleDatabaseUpdateCompaction(ctx, []byte("{")); err == nil {
		t.Fatal("malformed JSON was accepted")
	}
	var invalid *InvalidArgumentError
	if _, err := srv.handleDatabaseUpdateCompaction(ctx, []byte(`{"compaction":{"mode":"off"}}`)); !errors.As(err, &invalid) {
		t.Fatalf("missing name = %v", err)
	}
	var nf *database.NotFoundError
	if _, err := srv.handleDatabaseUpdateCompaction(ctx, []byte(`{"name":"nope","compaction":{"mode":"off"}}`)); !errors.As(err, &nf) {
		t.Fatalf("missing database = %v", err)
	}

	bare := NewServer(nil, nil, "localhost:0")
	var notConfigured *ServiceNotConfiguredError
	if _, err := bare.handleDatabaseUpdateCompaction(ctx, []byte(`{"name":"x"}`)); !errors.As(err, &notConfigured) {
		t.Fatalf("no database service = %v", err)
	}
}
