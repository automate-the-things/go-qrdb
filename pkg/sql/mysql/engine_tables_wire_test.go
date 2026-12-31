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

//go:build qrdb_mysql

package mysql

import (
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withdrawnEngineTables names each withdrawn engine table and the engine its
// refusal names.
var withdrawnEngineTables = []struct{ name, engine string }{
	{"qrdb_ts_datapoints", "time-series"},
	{"qrdb_ts_metrics", "time-series"},
	{"qrdb_vector_namespaces", "vector"},
	{"qrdb_vector_vectors", "vector"},
}

// TestMySQLWire_EngineTablesWithdrawn proves over a MySQL connection that no
// listing names an engine table and that every statement on one is refused as
// ER_NOT_SUPPORTED_YET (1235, SQLSTATE 42000), never answered with no rows.
func TestMySQLWire_EngineTablesWithdrawn(t *testing.T) {
	db := openRelationalWireDB(t)

	for _, list := range []string{
		"SHOW TABLES",
		"SELECT table_name FROM information_schema.tables WHERE table_schema = 'qrdb'",
	} {
		rows, err := db.Query(list)
		require.NoError(t, err, list)
		var names []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name), list)
			names = append(names, name)
		}
		require.NoError(t, rows.Err(), list)
		require.NoError(t, rows.Close(), list)
		assert.Equal(t, []string{"kv"}, names, list)
	}

	for _, tbl := range withdrawnEngineTables {
		for _, stmt := range []string{
			"SELECT * FROM " + tbl.name,
			"SELECT COUNT(*) FROM " + tbl.name,
			"INSERT INTO " + tbl.name + " VALUES (1)",
			"DELETE FROM " + tbl.name,
		} {
			t.Run(stmt, func(t *testing.T) {
				_, err := db.Exec(stmt)
				var myErr *gomysql.MySQLError
				require.ErrorAs(t, err, &myErr, "got %v", err)
				assert.Equal(t, uint16(1235), myErr.Number)
				assert.Equal(t, "42000", string(myErr.SQLState[:]))
				assert.Contains(t, myErr.Message, tbl.name)
				assert.Contains(t, myErr.Message, "the "+tbl.engine+" engine is not readable over SQL")
			})
		}
	}
}
