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

func TestE2E_UpdateDatabaseCompaction_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateCompaction", func(payload []byte) (uint16, []byte) {
		var req struct {
			Name       string                              `json:"name"`
			Compaction *transport.DatabaseCompactionConfig `json:"compaction"`
		}
		if err := json.Unmarshal(payload, &req); err != nil || req.Name != "events" || req.Compaction == nil {
			return wire.StatusInvalidArgument, nil
		}
		b, _ := json.Marshal(transport.DatabaseInfo{Name: req.Name, Compaction: req.Compaction})
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{
		Name: "events", Compaction: &transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 8},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseCompaction: %v", err)
	}
	if resp.Compaction == nil || resp.Compaction.Mode != "revision" || resp.Compaction.RetainRevisions != 8 {
		t.Fatalf("Compaction = %+v", resp.Compaction)
	}
}

func TestE2E_UpdateDatabaseCompaction_Errors(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateCompaction", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("not json")
	})
	if _, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "events"}); err == nil {
		t.Fatal("expected an unmarshal error")
	}
	srv.SetResponder("db.UpdateCompaction", func(_ []byte) (uint16, []byte) {
		return wire.StatusPermissionDenied, nil
	})
	if _, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "events"}); err == nil {
		t.Fatal("a refused call reported success")
	}
	_ = tr.Close()
	var closed *transport.ClosedError
	if _, err := tr.UpdateDatabaseCompaction(context.Background(), transport.UpdateDatabaseCompactionRequest{Name: "events"}); !errors.As(err, &closed) {
		t.Fatalf("closed transport = %v, want *ClosedError", err)
	}
}
