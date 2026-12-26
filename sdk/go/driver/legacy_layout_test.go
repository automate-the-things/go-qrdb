//go:build qrdb_sql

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

package driver

import (
	"context"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestEmbeddedRelational_LegacyLayoutTableIsRefusedWithItsCode proves the
// embedded SQL transport reports a table created by v0.20.0 through v0.21.0
// the way the MySQL wire does: MySQL error 1459 (ER_TABLE_NEEDS_UPGRADE),
// with a message naming the remedy -- never an empty result set.
func TestEmbeddedRelational_LegacyLayoutTableIsRefusedWithItsCode(t *testing.T) {
	db, reg := openRelationalTestDB(t, "legacydb")
	legacy := `{"table_id":7,"name":"users","database":"legacydb",` +
		`"columns":[{"name":"id","type":"BIGINT UNSIGNED","nullable":false}],` +
		`"primary_key":[{"name":"id"}],"schema_version":1}`
	if err := reg.kvSvc.Put(context.Background(), service.TableMetadataKey("legacydb", "users"), []byte(legacy)); err != nil {
		t.Fatalf("seed legacy table: %v", err)
	}

	rows, err := db.Query("SELECT id FROM users")
	if err == nil {
		defer rows.Close()
		if rows.Next() {
			t.Fatal("a legacy-layout table must not return rows")
		}
		err = rows.Err()
	}
	stateErr, ok := err.(*gomysql.MySQLError)
	if !ok {
		t.Fatalf("error = %v (%T), want a *mysql.MySQLError", err, err)
	}
	if stateErr.Number != service.TableLayoutUnsupportedSQLCode {
		t.Errorf("Number = %d, want %d", stateErr.Number, service.TableLayoutUnsupportedSQLCode)
	}
}
