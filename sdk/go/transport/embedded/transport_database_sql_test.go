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

package embedded

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestEmbeddedDatabase_SQLConfig_RealService(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	tr := newExtTransport(t, WithDatabaseService(service.NewDatabaseService(mgr)))
	ctx := context.Background()

	created, err := tr.CreateDatabase(ctx, transport.CreateDatabaseRequest{
		Name: "shop", Backend: "memory",
		SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if created.SQL == nil || created.SQL.Concurrency != "pessimistic" {
		t.Fatalf("created SQL = %+v, want pessimistic", created.SQL)
	}

	updated, err := tr.UpdateDatabaseSQL(ctx, transport.UpdateDatabaseSQLRequest{
		Name: "shop", SQL: &transport.DatabaseSQLConfig{Concurrency: "optimistic"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL: %v", err)
	}
	if updated.SQL == nil || updated.SQL.Concurrency != "optimistic" {
		t.Fatalf("updated SQL = %+v, want optimistic", updated.SQL)
	}

	var invalid *database.InvalidConcurrencyError
	if _, err := tr.UpdateDatabaseSQL(ctx, transport.UpdateDatabaseSQLRequest{
		Name: "shop", SQL: &transport.DatabaseSQLConfig{Concurrency: "eager"},
	}); !errors.As(err, &invalid) {
		t.Fatalf("eager = %v, want *InvalidConcurrencyError", err)
	}
}

func TestEmbeddedDatabase_UpdateSQL_NilService(t *testing.T) {
	tr := newExtTransport(t)
	var nilSvc *NilServiceError
	if _, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{Name: "db"}); !errors.As(err, &nilSvc) {
		t.Fatalf("nil service = %v, want *NilServiceError", err)
	}
}
