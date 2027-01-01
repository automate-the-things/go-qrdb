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

package grpc

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestGRPCDatabase_UpdateDatabaseCompaction_RoundTrip(t *testing.T) {
	addr, stop := startDatabaseServer(t)
	defer stop()
	tr, cleanup := connectDatabaseTransport(t, addr)
	defer cleanup()

	info, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{
		Name: "testdb", Compaction: &transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 6},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseCompaction: %v", err)
	}
	if info.Compaction == nil || info.Compaction.Mode != "revision" || info.Compaction.RetainRevisions != 6 {
		t.Fatalf("Compaction = %+v", info.Compaction)
	}

	info, err = tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "testdb"})
	if err != nil || info.Compaction != nil {
		t.Fatalf("clear = %+v, %v", info, err)
	}
}
