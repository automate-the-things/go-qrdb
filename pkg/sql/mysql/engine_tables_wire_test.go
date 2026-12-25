// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
