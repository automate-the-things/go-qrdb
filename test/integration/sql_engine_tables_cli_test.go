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

//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// sqlEngineTables names every withdrawn engine table with the engine its
// refusal names (OD-12, docs/databases/architecture.md). The daemon the
// integration fixtures build carries qrdb_ts and qrdb_vector
// (qrdbdharness.DefaultBuildTags), so the engines are compiled in on every
// node these tests start and the tables are refused all the same.
var sqlEngineTables = []struct {
	name   string
	engine string
}{
	{"qrdb_ts_datapoints", "time-series"},
	{"qrdb_ts_metrics", "time-series"},
	{"qrdb_vector_namespaces", "vector"},
	{"qrdb_vector_vectors", "vector"},
}

// TestSQLEngineTables_CLI_PerProtocol drives `qrdb sql query` on every CLI
// transport against the four reserved engine tables: a query on one fails
// with an error naming the table and its engine, never an empty result, SHOW
// TABLES lists kv and none of them, and the old unprefixed names are not
// tables at all.
func TestSQLEngineTables_CLI_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			for _, tbl := range sqlEngineTables {
				out, err := runCLIProto(t, node, proto, "sql", "query", "--output", "json",
					"SELECT * FROM "+tbl.name)
				if err == nil {
					t.Fatalf("[%s] SELECT * FROM %s succeeded, want the withdrawn table refusal (output: %s)", proto.name, tbl.name, out)
				}
				want := "table " + tbl.name + " is not served: the " + tbl.engine + " engine is not readable over SQL"
				if !strings.Contains(out, want) {
					t.Fatalf("[%s] SELECT * FROM %s = %q, want it to contain %q", proto.name, tbl.name, out, want)
				}
			}

			out, err := runCLIProto(t, node, proto, "sql", "query", "--output", "json", "SHOW TABLES")
			if err != nil {
				t.Fatalf("[%s] SHOW TABLES: %v\noutput: %s", proto.name, err, out)
			}
			var show sqlCLIQueryResult
			if jerr := json.Unmarshal([]byte(out), &show); jerr != nil {
				t.Fatalf("[%s] decode SHOW TABLES JSON: %v\noutput: %s", proto.name, jerr, out)
			}
			listed := map[string]bool{}
			for _, row := range show.Rows {
				for _, v := range row {
					listed[fmt.Sprint(v)] = true
				}
			}
			if !listed["kv"] {
				t.Fatalf("[%s] SHOW TABLES = %v, want it to list kv", proto.name, show.Rows)
			}
			for _, tbl := range sqlEngineTables {
				if listed[tbl.name] {
					t.Fatalf("[%s] SHOW TABLES = %v, want it not to list %s", proto.name, show.Rows, tbl.name)
				}
			}

			for _, old := range []string{"metrics", "vectors"} {
				out, err := runCLIProto(t, node, proto, "sql", "query", "SELECT * FROM "+old)
				if err == nil {
					t.Fatalf("[%s] SELECT * FROM %s succeeded, want table not found (output: %s)", proto.name, old, out)
				}
				if !strings.Contains(out, "table not found") {
					t.Fatalf("[%s] SELECT * FROM %s = %q, want it to contain %q", proto.name, old, out, "table not found")
				}
			}
		})
	}
}

// TestSQLEngineTables_UserTablesNamedLikeEngineTables proves over the MySQL
// and PostgreSQL wires that the old engine table names are ordinary user
// table names now, and that the reserved qrdb_ names are refused for CREATE
// TABLE and RENAME TABLE in any letter case and for a query. Both wires share the node's default database, so each wire uses
// its own pair of user table names.
func TestSQLEngineTables_UserTablesNamedLikeEngineTables(t *testing.T) {
	_, mysqlPort, pgsqlPort, ca := startSingleNodeWithSQL(t)
	certPath, keyPath := ca.boundAdminCert(t, t.TempDir())

	// assertRefused asserts a statement on a reserved table name is refused
	// with the wire's standard code and a message holding phrase and name.
	// want is the code the call site's wire sends: the MySQL error number
	// (SQLSTATE 42000 in every case) or the PostgreSQL SQLSTATE.
	assertRefused := func(t *testing.T, wire, stmt, phrase, name, want string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("[%s] %s succeeded, want it refused", wire, stmt)
		}
		msg := strings.ToLower(err.Error())
		if !strings.Contains(msg, phrase) || !strings.Contains(msg, name) {
			t.Fatalf("[%s] %s error = %q, want it to contain %q and name the table %s", wire, stmt, err.Error(), phrase, name)
		}
		var pgErr *pgconn.PgError
		var myErr *gomysql.MySQLError
		switch {
		case wire == "pgsql" && errors.As(err, &pgErr):
			if pgErr.Code != want {
				t.Fatalf("[%s] %s refused with SQLSTATE %s, want %s", wire, stmt, pgErr.Code, want)
			}
		case wire == "mysql" && errors.As(err, &myErr):
			got := fmt.Sprintf("%d", myErr.Number)
			if got != want || string(myErr.SQLState[:]) != "42000" {
				t.Fatalf("[%s] %s refused with MySQL error %s (SQLSTATE %s), want %s (SQLSTATE 42000)",
					wire, stmt, got, string(myErr.SQLState[:]), want)
			}
		default:
			t.Fatalf("[%s] %s refused with %T, want the wire's own error type", wire, stmt, err)
		}
	}

	// assertReserved is the refusal of a CREATE or RENAME: MySQL
	// ER_WRONG_TABLE_NAME (1103), PostgreSQL 42939 reserved_name.
	assertReserved := func(t *testing.T, wire, stmt, name, want string, err error) {
		t.Helper()
		assertRefused(t, wire, stmt, "reserved", name, want, err)
	}

	wantListed := []string{"kv", "metrics", "vectors", "datapoints", "namespaces"}
	assertListed := func(t *testing.T, wire string, listed map[string]bool) {
		t.Helper()
		for _, want := range wantListed {
			if !listed[want] {
				t.Fatalf("[%s] SHOW TABLES = %v, want it to list %s", wire, listed, want)
			}
		}
		for _, tbl := range sqlEngineTables {
			if listed[tbl.name] {
				t.Fatalf("[%s] SHOW TABLES = %v, want it not to list %s", wire, listed, tbl.name)
			}
		}
	}

	t.Run("mysql", func(t *testing.T) {
		db := waitForMySQL(t, ca, certPath, keyPath, mysqlPort, "admin")
		for _, name := range []string{"metrics", "vectors"} {
			if _, err := db.Exec("CREATE TABLE " + name + " (id BIGINT PRIMARY KEY, label VARCHAR(64))"); err != nil {
				t.Fatalf("[mysql] CREATE TABLE %s: %v", name, err)
			}
			if _, err := db.Exec("INSERT INTO "+name+" (id, label) VALUES (?, ?)", 1, "mysql-"+name); err != nil {
				t.Fatalf("[mysql] INSERT INTO %s: %v", name, err)
			}
			var label string
			if err := db.QueryRow("SELECT label FROM "+name+" WHERE id = ?", 1).Scan(&label); err != nil {
				t.Fatalf("[mysql] SELECT FROM %s: %v", name, err)
			}
			if label != "mysql-"+name {
				t.Fatalf("[mysql] SELECT FROM %s label = %q, want %q", name, label, "mysql-"+name)
			}
		}

		_, err := db.Exec("CREATE TABLE qrdb_ts_metrics (id BIGINT PRIMARY KEY)")
		assertReserved(t, "mysql", "CREATE TABLE qrdb_ts_metrics", "qrdb_ts_metrics", "1103", err)
		_, err = db.Exec("CREATE TABLE QRDB_Vector_Vectors (id BIGINT PRIMARY KEY)")
		assertReserved(t, "mysql", "CREATE TABLE QRDB_Vector_Vectors", "qrdb_vector_vectors", "1103", err)
		_, err = db.Exec("RENAME TABLE metrics TO qrdb_ts_datapoints")
		assertReserved(t, "mysql", "RENAME TABLE metrics TO qrdb_ts_datapoints", "qrdb_ts_datapoints", "1103", err)

		for _, tbl := range sqlEngineTables {
			var count int
			stmt := "SELECT COUNT(*) FROM " + tbl.name
			err := db.QueryRow(stmt).Scan(&count)
			assertRefused(t, "mysql", stmt, "the "+tbl.engine+" engine is not readable over sql", tbl.name, "1235", err)
		}
	})

	t.Run("pgsql", func(t *testing.T) {
		conn := waitForPgSQL(t, ca, certPath, keyPath, pgsqlPort, "admin")
		ctx := context.Background()
		for _, name := range []string{"datapoints", "namespaces"} {
			if _, err := conn.Exec(ctx, "CREATE TABLE "+name+" (id BIGINT PRIMARY KEY, label VARCHAR(64))"); err != nil {
				t.Fatalf("[pgsql] CREATE TABLE %s: %v", name, err)
			}
			if _, err := conn.Exec(ctx, "INSERT INTO "+name+" (id, label) VALUES ($1, $2)", 1, "pgsql-"+name); err != nil {
				t.Fatalf("[pgsql] INSERT INTO %s: %v", name, err)
			}
			var label string
			if err := conn.QueryRow(ctx, "SELECT label FROM "+name+" WHERE id = $1", 1).Scan(&label); err != nil {
				t.Fatalf("[pgsql] SELECT FROM %s: %v", name, err)
			}
			if label != "pgsql-"+name {
				t.Fatalf("[pgsql] SELECT FROM %s label = %q, want %q", name, label, "pgsql-"+name)
			}
		}

		_, err := conn.Exec(ctx, "CREATE TABLE qrdb_vector_namespaces (id BIGINT PRIMARY KEY)")
		assertReserved(t, "pgsql", "CREATE TABLE qrdb_vector_namespaces", "qrdb_vector_namespaces", "42939", err)
		_, err = conn.Exec(ctx, "CREATE TABLE QRDB_Vector_Vectors (id BIGINT PRIMARY KEY)")
		assertReserved(t, "pgsql", "CREATE TABLE QRDB_Vector_Vectors", "qrdb_vector_vectors", "42939", err)
		_, err = conn.Exec(ctx, "ALTER TABLE datapoints RENAME TO qrdb_ts_datapoints")
		assertReserved(t, "pgsql", "ALTER TABLE datapoints RENAME TO qrdb_ts_datapoints", "qrdb_ts_datapoints", "42939", err)

		for _, tbl := range sqlEngineTables {
			var count int64
			stmt := "SELECT COUNT(*) FROM " + tbl.name
			err := conn.QueryRow(ctx, stmt).Scan(&count)
			assertRefused(t, "pgsql", stmt, "the "+tbl.engine+" engine is not readable over sql", tbl.name, "0A000", err)
		}
	})

	// Both wires share the node's default database, so SHOW TABLES over
	// either wire lists every user table created above and none of the
	// engine tables. Both wires are read: MySQL, then PostgreSQL with pgx's
	// default (extended) protocol and with the simple query protocol.
	t.Run("show tables mysql", func(t *testing.T) {
		db := waitForMySQL(t, ca, certPath, keyPath, mysqlPort, "admin")
		rows, err := db.Query("SHOW TABLES")
		if err != nil {
			t.Fatalf("[mysql] SHOW TABLES: %v", err)
		}
		defer rows.Close()
		listed := map[string]bool{}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatalf("[mysql] SHOW TABLES scan: %v", err)
			}
			listed[name] = true
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("[mysql] SHOW TABLES rows: %v", err)
		}
		assertListed(t, "mysql", listed)
	})

	for _, mode := range []struct {
		name string
		exec pgx.QueryExecMode
	}{
		{"show tables pgsql extended", pgx.QueryExecModeCacheStatement},
		{"show tables pgsql simple", pgx.QueryExecModeSimpleProtocol},
	} {
		t.Run(mode.name, func(t *testing.T) {
			conn := waitForPgSQL(t, ca, certPath, keyPath, pgsqlPort, "admin")
			rows, err := conn.Query(context.Background(), "SHOW TABLES", mode.exec)
			if err != nil {
				t.Fatalf("[%s] SHOW TABLES: %v", mode.name, err)
			}
			defer rows.Close()
			listed := map[string]bool{}
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					t.Fatalf("[%s] SHOW TABLES scan: %v", mode.name, err)
				}
				listed[name] = true
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("[%s] SHOW TABLES rows: %v", mode.name, err)
			}
			assertListed(t, mode.name, listed)
		})
	}
}
