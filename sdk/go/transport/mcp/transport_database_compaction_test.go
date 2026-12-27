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
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestMCP_Database_UpdateDatabaseCompaction(t *testing.T) {
	tr, cleanup := connectDatabaseBarrierInProcess(t, newMockDatabaseSvc())
	defer cleanup()

	info, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{
		Name: "mydb", Compaction: &transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 4},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseCompaction: %v", err)
	}
	if info.Compaction == nil || info.Compaction.Mode != "revision" || info.Compaction.RetainRevisions != 4 {
		t.Fatalf("Compaction = %+v", info.Compaction)
	}

	info, err = tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{
		Name: "mydb", Compaction: &transport.DatabaseCompactionConfig{Mode: "period", RetainPeriod: "3h"},
	})
	if err != nil || info.Compaction == nil || info.Compaction.RetainPeriod != "3h" {
		t.Fatalf("period = %+v, %v", info, err)
	}

	// A nil policy turns it off, as on every other transport.
	info, err = tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "mydb"})
	if err != nil || info.Compaction != nil {
		t.Fatalf("off = %+v, %v", info, err)
	}

	tr.closed.Store(true)
	if _, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "mydb"}); err == nil {
		t.Fatal("expected a closed-transport error")
	}
}
