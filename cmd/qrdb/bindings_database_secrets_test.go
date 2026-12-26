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

package main

import (
	"encoding/json"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire/dbwiretest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// A database's discovery secrets are write-only on the desktop too: what the
// bindings hand the frontend -- serialised as JSON, as Wails does -- carries
// none of them, only that each one is set.
func TestDatabaseBinding_SecretsNeverReadBack(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir())
	dbwiretest.ClaimShards(t, mgr)
	t.Cleanup(func() { _ = mgr.Close() })
	svc := service.NewDatabaseService(mgr)
	dbwiretest.Seed(t, svc)
	b := NewDatabaseBinding(testLogger(t), newTestConnectionBinding(t, newMockKVService(), newMockAdminService(),
		embedded.WithDatabaseService(svc)))

	encode := func(v any) []byte {
		out, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	info, err := b.Get(dbwiretest.Name)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	dbwiretest.AssertNoSecrets(t, "desktop DatabaseBinding.Get", encode(info))

	infos, err := b.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	dbwiretest.AssertNoSecrets(t, "desktop DatabaseBinding.List", encode(infos))

	updated, err := b.UpdateSQL(dbwiretest.Name, &transport.UpdateDatabaseSQLRequest{SQL: &transport.DatabaseSQLConfig{Concurrency: "optimistic"}})
	if err != nil {
		t.Fatalf("UpdateSQL: %v", err)
	}
	dbwiretest.AssertNoSecrets(t, "desktop DatabaseBinding.UpdateSQL", encode(updated))
}
