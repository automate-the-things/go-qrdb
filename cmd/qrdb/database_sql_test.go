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

//go:build qrdb_sql

package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestDatabaseCreate_SQLConcurrencyFlag and TestDatabaseUpdateSQL_Command
// exercise "database create"'s --sql-concurrency flag and the "database
// update-sql" subcommand, both qrdb_sql-only (database_sql_cmd.go,
// database.go), so this file carries the same tag. See
// database_service_helper_test.go for the shared, untagged
// newRealCLIDatabaseService helper.
func TestDatabaseCreate_SQLConcurrencyFlag(t *testing.T) {
	svc := newRealCLIDatabaseService(t)
	output, err := executeDatabaseCmd(t, svc, "create", "shop", "--backend", "memory", "--sql-concurrency", "pessimistic")
	if err != nil {
		t.Fatalf("create error: %v", err)
	}
	if !strings.Contains(output, "Concurrency: pessimistic") {
		t.Fatalf("output missing the SQL concurrency: %q", output)
	}
	info, err := svc.Get("shop")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if info.SQL.EffectiveConcurrency() != database.ConcurrencyPessimistic {
		t.Fatalf("stored SQL = %+v, want pessimistic", info.SQL)
	}
}

func TestDatabaseUpdateSQL_Command(t *testing.T) {
	svc := newRealCLIDatabaseService(t)
	if _, err := executeDatabaseCmd(t, svc, "create", "shop", "--backend", "memory"); err != nil {
		t.Fatalf("create error: %v", err)
	}

	output, err := executeDatabaseCmd(t, svc, "update-sql", "shop", "--concurrency", "pessimistic")
	if err != nil {
		t.Fatalf("update-sql error: %v", err)
	}
	if !strings.Contains(output, "Concurrency: pessimistic") {
		t.Fatalf("output missing the SQL concurrency: %q", output)
	}

	_, err = executeDatabaseCmd(t, svc, "update-sql", "shop", "--concurrency", "eager")
	var invalid *database.InvalidConcurrencyError
	if !errors.As(err, &invalid) {
		t.Fatalf("eager = %v, want *InvalidConcurrencyError", err)
	}

	if _, err := executeDatabaseCmd(t, svc, "update-sql", "shop"); err == nil {
		t.Fatal("update-sql without --concurrency must fail")
	}
}
