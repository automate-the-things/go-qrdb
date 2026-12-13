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

//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// The statement texts below mirror sdk/typescript/src/sql-schema.ts
// (listTablesStatement, describeColumnsStatement, describeIndexesStatement,
// showGrantsStatement, grantStatement, revokeStatement and
// revokeStatementForGrant). The webui's SQL tab sends exactly these through
// /sql/query, so a server change that refuses one of them, or renames a
// column the SDK reads, fails here first (row #1883, docs/plans/1883.md
// slice 1).

// schemaIdent mirrors quoteIdent: a backtick-quoted identifier with an
// embedded backtick doubled.
func schemaIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// schemaAccount mirrors quoteAccount: a single-quoted account name at host
// %, with a backslash escaped and an embedded quote doubled.
func schemaAccount(grantee string) string {
	escaped := strings.ReplaceAll(grantee, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, "'", "''")
	return "'" + escaped + "'@'%'"
}

func listTablesSQL(database string) string {
	return "SHOW FULL TABLES FROM " + schemaIdent(database)
}

func describeColumnsSQL(database, table string) string {
	return "SHOW COLUMNS FROM " + schemaIdent(table) + " FROM " + schemaIdent(database)
}

func describeIndexesSQL(database, table string) string {
	return "SHOW INDEX FROM " + schemaIdent(table) + " FROM " + schemaIdent(database)
}

func showGrantsSQL(grantee string) string {
	return "SHOW GRANTS FOR " + schemaAccount(grantee)
}

// grantTarget mirrors privilegeTarget: `db`.* without a table, `db`.`t`
// with one, and the column list after each privilege.
func grantTarget(database, table string, privileges, columns []string) (string, string) {
	colList := ""
	if len(columns) > 0 {
		quoted := make([]string, len(columns))
		for i, c := range columns {
			quoted[i] = schemaIdent(c)
		}
		colList = " (" + strings.Join(quoted, ", ") + ")"
	}
	privs := make([]string, len(privileges))
	for i, p := range privileges {
		privs[i] = p + colList
	}
	on := schemaIdent(database) + ".*"
	if table != "" {
		on = schemaIdent(database) + "." + schemaIdent(table)
	}
	return strings.Join(privs, ", "), on
}

func grantSQL(database, table, grantee string, privileges, columns []string, withGrantOption bool) string {
	privs, on := grantTarget(database, table, privileges, columns)
	option := ""
	if withGrantOption {
		option = " WITH GRANT OPTION"
	}
	return "GRANT " + privs + " ON " + on + " TO " + schemaAccount(grantee) + option
}

// revokeSQLs mirrors revokeStatements.
func revokeSQLs(database, table, grantee string, privileges, columns []string, withGrantOption bool) []string {
	privs, on := grantTarget(database, table, privileges, columns)
	return splitRevoke(privs, withGrantOption, on, schemaAccount(grantee))
}

// splitRevoke mirrors the SDK's splitRevoke: the parser refuses
// "REVOKE ALL PRIVILEGES, GRANT OPTION ON ...", so ALL PRIVILEGES with
// GRANT OPTION is revoked as the nine data privileges and GRANT OPTION in
// one statement (one compare-and-swap); any other list takes GRANT OPTION
// as one more entry.
func splitRevoke(privs string, withGrantOption bool, on, account string) []string {
	tail := " ON " + on + " FROM " + account
	if privs == "ALL PRIVILEGES" {
		if withGrantOption {
			return []string{"REVOKE ALTER, CREATE, DELETE, DROP, INDEX, INSERT, REFERENCES, SELECT, UPDATE, GRANT OPTION" + tail}
		}
		return []string{"REVOKE ALL" + tail}
	}
	if !withGrantOption {
		return []string{"REVOKE " + privs + tail}
	}
	return []string{"REVOKE " + privs + ", GRANT OPTION" + tail}
}

// grantLineQuotedIdent and grantLineTail mirror QUOTED_IDENT and GRANT_TAIL:
// the shape of a SHOW GRANTS line the SDK parses and replays as a REVOKE.
const grantLineQuotedIdent = "`(?:[^`]|``)*`"

var grantLineRE = regexp.MustCompile("^GRANT (.+?) ON ((?:" + grantLineQuotedIdent + `|\*)\.(?:` +
	grantLineQuotedIdent + `|\*)) TO (` + grantLineQuotedIdent + "@`%`)( WITH GRANT OPTION)?$")

// revokeSQLForGrantLine mirrors revokeStatementForGrant for the lines this
// test produces (no quoted " ON " inside a column name).
func revokeSQLForGrantLine(t *testing.T, line string) []string {
	t.Helper()
	m := grantLineRE.FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("SHOW GRANTS line %q does not have the shape the SDK parses", line)
	}
	if m[1] == "USAGE" {
		return []string{"REVOKE GRANT OPTION ON " + m[2] + " FROM " + m[3]}
	}
	return splitRevoke(m[1], m[4] != "", m[2], m[3])
}

// schemaCell reads a result cell the way the SDK's cell() does: by column
// name, as a string.
func schemaCell(t *testing.T, row map[string]any, column string) string {
	t.Helper()
	v, ok := row[column]
	if !ok {
		t.Fatalf("result row has no column %q (row: %v)", column, row)
	}
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func requireColumns(t *testing.T, label string, res sqlQueryResponse, want ...string) {
	t.Helper()
	for _, c := range want {
		if !slices.ContainsFunc(res.Columns, func(got string) bool { return strings.EqualFold(got, c) }) {
			t.Fatalf("%s: columns %v lack %q, which the SDK reads", label, res.Columns, c)
		}
	}
}

// grantLines runs the SDK's SHOW GRANTS and drops the GRANT USAGE ON *.*
// line the server always reports first; it mirrors parseGrants
// (sdk/typescript/src/sql-schema.ts), so showGrants returns these lines.
func grantLines(t *testing.T, client *http.Client, port int, database, grantee string) []string {
	t.Helper()
	res := sqlQueryHTTPOK(t, client, port, database, showGrantsSQL(grantee))
	if len(res.Columns) != 1 || !strings.HasPrefix(res.Columns[0], "Grants for ") {
		t.Fatalf("SHOW GRANTS columns = %v, want one column named \"Grants for ...\"", res.Columns)
	}
	var lines []string
	for _, row := range res.Rows {
		line := schemaCell(t, row, res.Columns[0])
		if strings.HasPrefix(line, "GRANT USAGE ON *.* TO ") {
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

// waitForGrantLines polls SHOW GRANTS on port until it returns want, for a
// follower that applies a replicated grant after the leader does.
func waitForGrantLines(t *testing.T, client *http.Client, port int, database, grantee string, want []string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var got []string
	for {
		got = grantLines(t, client, port, database, grantee)
		if slices.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("SHOW GRANTS for %q on port %d = %q, want %q", grantee, port, got, want)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

const (
	schemaTestTable   = "orders"
	schemaTestSecond  = "order_lines"
	schemaTestGrantee = "alice"
	schemaTestOddUser = "o'b`r\\x"
)

// createSchemaTestTables creates, over the MySQL wire (the REST path is
// read-only), a table with a primary key, a secondary index and a nullable
// column, and a second table. A table name holds only letters, digits and
// underscores (the server refuses others), so the quoting round-trip below
// runs on the grantee name.
func createSchemaTestTables(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		"CREATE TABLE " + schemaIdent(schemaTestTable) +
			" (id INT PRIMARY KEY, owner VARCHAR(64) NOT NULL, note VARCHAR(255) NULL)",
		"CREATE INDEX idx_orders_owner ON " + schemaIdent(schemaTestTable) + " (owner)",
		"CREATE TABLE " + schemaIdent(schemaTestSecond) + " (id INT PRIMARY KEY)",
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

// assertSchemaStatements sends the SDK's listTables and describeTable
// statements through REST and checks every column and value the SDK reads.
func assertSchemaStatements(t *testing.T, client *http.Client, port int, database string) {
	t.Helper()

	tables := sqlQueryHTTPOK(t, client, port, database, listTablesSQL(database))
	nameCol := ""
	for _, c := range tables.Columns {
		if strings.HasPrefix(strings.ToLower(c), "tables_in_") {
			nameCol = c
		}
	}
	if nameCol == "" {
		t.Fatalf("SHOW FULL TABLES columns = %v, want a Tables_in_<db> column", tables.Columns)
	}
	requireColumns(t, "SHOW FULL TABLES", tables, "Table_type")
	found := map[string]string{}
	for _, row := range tables.Rows {
		found[schemaCell(t, row, nameCol)] = schemaCell(t, row, "Table_type")
	}
	for _, name := range []string{schemaTestTable, schemaTestSecond} {
		if found[name] != "BASE TABLE" {
			t.Fatalf("SHOW FULL TABLES: %q has Table_type %q, want BASE TABLE (tables: %v)", name, found[name], found)
		}
	}

	cols := sqlQueryHTTPOK(t, client, port, database, describeColumnsSQL(database, schemaTestTable))
	requireColumns(t, "SHOW COLUMNS", cols, "Field", "Type", "Null", "Key", "Default", "Extra")
	byField := map[string]map[string]any{}
	for _, row := range cols.Rows {
		byField[schemaCell(t, row, "Field")] = row
	}
	if len(byField) != 3 {
		t.Fatalf("SHOW COLUMNS FROM %s: fields %v, want id, owner, note", schemaTestTable, cols.Rows)
	}
	if got := schemaCell(t, byField["id"], "Key"); got != "PRI" {
		t.Fatalf("SHOW COLUMNS: id Key = %q, want PRI", got)
	}
	if got := schemaCell(t, byField["note"], "Null"); !strings.EqualFold(got, "YES") {
		t.Fatalf("SHOW COLUMNS: note Null = %q, want YES", got)
	}
	if got := schemaCell(t, byField["owner"], "Null"); !strings.EqualFold(got, "NO") {
		t.Fatalf("SHOW COLUMNS: owner Null = %q, want NO", got)
	}
	if got := strings.ToLower(schemaCell(t, byField["owner"], "Type")); !strings.HasPrefix(got, "varchar(64)") {
		t.Fatalf("SHOW COLUMNS: owner Type = %q, want varchar(64)", got)
	}

	second := sqlQueryHTTPOK(t, client, port, database, describeColumnsSQL(database, schemaTestSecond))
	if len(second.Rows) != 1 || schemaCell(t, second.Rows[0], "Field") != "id" {
		t.Fatalf("SHOW COLUMNS FROM %s: rows %v, want one field id", schemaTestSecond, second.Rows)
	}

}

// assertIndexStatement sends the SDK's SHOW INDEX through REST and checks
// the PRIMARY key and the secondary index with the columns the SDK reads.
func assertIndexStatement(t *testing.T, client *http.Client, port int, database string) {
	t.Helper()
	idx := sqlQueryHTTPOK(t, client, port, database, describeIndexesSQL(database, schemaTestTable))
	requireColumns(t, "SHOW INDEX", idx, "Key_name", "Column_name", "Non_unique", "Seq_in_index")
	indexes := map[string]map[string]any{}
	for _, row := range idx.Rows {
		indexes[strings.ToLower(schemaCell(t, row, "Key_name"))] = row
	}
	primary, ok := indexes["primary"]
	if !ok {
		t.Fatalf("SHOW INDEX FROM %s: no PRIMARY (rows %v)", schemaTestTable, idx.Rows)
	}
	if got := schemaCell(t, primary, "Non_unique"); got != "0" && got != "false" {
		t.Fatalf("SHOW INDEX: PRIMARY Non_unique = %q, want 0", got)
	}
	if got := schemaCell(t, primary, "Column_name"); got != "id" {
		t.Fatalf("SHOW INDEX: PRIMARY Column_name = %q, want id", got)
	}
	owner, ok := indexes["idx_orders_owner"]
	if !ok {
		t.Fatalf("SHOW INDEX FROM %s: no idx_orders_owner (rows %v)", schemaTestTable, idx.Rows)
	}
	if got := schemaCell(t, owner, "Non_unique"); got != "1" && got != "true" {
		t.Fatalf("SHOW INDEX: idx_orders_owner Non_unique = %q, want 1", got)
	}
	if got := schemaCell(t, owner, "Seq_in_index"); got != "1" {
		t.Fatalf("SHOW INDEX: idx_orders_owner Seq_in_index = %q, want 1", got)
	}
}

// seedSchemaTestRows inserts the orders rows assertIndexedSelects reads: ids
// 1-4, with bob owning two of them so the secondary index has a
// multi-row key.
func seedSchemaTestRows(t *testing.T, db *sql.DB) {
	t.Helper()
	s := "INSERT INTO " + schemaIdent(schemaTestTable) + " (id, owner, note) VALUES " +
		"(1, 'alice', 'a'), (2, 'bob', 'b'), (3, 'carol', 'c'), (4, 'bob', 'd')"
	if _, err := db.Exec(s); err != nil {
		t.Fatalf("%s: %v", s, err)
	}
}

// assertIndexedSelects sends primary-key (equality, range, BETWEEN, miss)
// and secondary-index WHEREs over the orders table through the read-only
// REST /sql/query. That surface's tables are index-addressable (SHOW INDEX
// lists their indexes), so the analyzer plans an indexed access for these
// filters; each must return exactly the matching rows, in id order.
func assertIndexedSelects(t *testing.T, client *http.Client, port int, database string) {
	t.Helper()
	table := schemaIdent(database) + "." + schemaIdent(schemaTestTable)
	ids := func(query string) []string {
		res := sqlQueryHTTPOK(t, client, port, database, query)
		got := make([]string, 0, len(res.Rows))
		for _, row := range res.Rows {
			got = append(got, schemaCell(t, row, "id"))
		}
		return got
	}

	// The rows were written on another connection (on the Raft leader for
	// the Raft test): wait until a full scan on this node sees them all,
	// so the indexed reads below are judged against settled data.
	all := []string{"1", "2", "3", "4"}
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := ids("SELECT id FROM " + table + " ORDER BY id")
		if slices.Equal(got, all) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("full scan of %s on port %d = %q, want %q", schemaTestTable, port, got, all)
		}
		time.Sleep(250 * time.Millisecond)
	}

	cases := []struct {
		name  string
		where string
		want  []string
	}{
		{"pk equality", "id = 2", []string{"2"}},
		{"pk range", "id > 1 AND id < 4", []string{"2", "3"}},
		{"pk between", "id BETWEEN 2 AND 3", []string{"2", "3"}},
		{"pk miss", "id = 99", []string{}},
		{"secondary index", "owner = 'bob'", []string{"2", "4"}},
		{"secondary miss", "owner = 'nobody'", []string{}},
	}
	for _, tc := range cases {
		q := "SELECT id FROM " + table + " WHERE " + tc.where + " ORDER BY id"
		if got := ids(q); !slices.Equal(got, tc.want) {
			t.Fatalf("%s: %s on port %d = %q, want %q", tc.name, q, port, got, tc.want)
		}
	}
}

// assertPrivilegeStatements grants through grantPort, reads the grants back
// through readPort (another node on raft), and revokes each line with the
// REVOKE the SDK replays from it.
func assertPrivilegeStatements(t *testing.T, client *http.Client, grantPort, readPort int, database string) {
	t.Helper()

	run := func(q string) { sqlQueryHTTPOK(t, client, grantPort, database, q) }
	runAll := func(qs []string) {
		for _, q := range qs {
			run(q)
		}
	}

	run(grantSQL(database, schemaTestTable, schemaTestGrantee, []string{"SELECT", "INSERT"}, nil, true))
	run(grantSQL(database, schemaTestTable, schemaTestGrantee, []string{"UPDATE"}, []string{"note"}, false))
	run(grantSQL(database, "", schemaTestGrantee, []string{"ALL PRIVILEGES"}, nil, true))

	lines := grantLines(t, client, grantPort, database, schemaTestGrantee)
	db := schemaIdent(database)
	tbl := db + "." + schemaIdent(schemaTestTable)
	account := "`" + schemaTestGrantee + "`@`%`"
	wantDB := "GRANT ALL PRIVILEGES ON " + db + ".* TO " + account + " WITH GRANT OPTION"
	if !slices.Contains(lines, wantDB) {
		t.Fatalf("SHOW GRANTS lines %q lack the database tier %q", lines, wantDB)
	}
	var tableLine string
	for _, l := range lines {
		if strings.Contains(l, " ON "+tbl+" TO ") {
			tableLine = l
		}
	}
	if tableLine == "" {
		t.Fatalf("SHOW GRANTS lines %q lack a line on %s", lines, tbl)
	}
	if !strings.HasSuffix(tableLine, " WITH GRANT OPTION") {
		t.Fatalf("SHOW GRANTS table line %q lacks WITH GRANT OPTION", tableLine)
	}
	for _, part := range []string{"SELECT", "INSERT", "UPDATE (`note`)"} {
		if !strings.Contains(tableLine, part) {
			t.Fatalf("SHOW GRANTS table line %q lacks %q", tableLine, part)
		}
	}
	if len(lines) != 2 {
		t.Fatalf("SHOW GRANTS lines = %q, want the database tier and one table line", lines)
	}

	// On raft the grant made through one node is read on another.
	if readPort != grantPort {
		waitForGrantLines(t, client, readPort, database, schemaTestGrantee, lines)
	}

	// revoke({withGrantOption}) adds GRANT OPTION: the database tier loses
	// delegation only, then its line is revoked as the UI does, by replay.
	runAll(revokeSQLs(database, "", schemaTestGrantee, []string{"ALL PRIVILEGES"}, nil, true))
	after := grantLines(t, client, grantPort, database, schemaTestGrantee)
	if slices.ContainsFunc(after, func(l string) bool { return strings.Contains(l, " ON "+db+".* ") }) {
		t.Fatalf("after REVOKE ALL PRIVILEGES, GRANT OPTION the database tier remains: %q", after)
	}
	if !slices.Contains(after, tableLine) {
		t.Fatalf("revoking the database tier changed the table line: %q, want %q kept", after, tableLine)
	}

	runAll(revokeSQLForGrantLine(t, tableLine))
	if left := grantLines(t, client, grantPort, database, schemaTestGrantee); len(left) != 0 {
		t.Fatalf("after the replayed REVOKE of %q, SHOW GRANTS still has %q", tableLine, left)
	}

	// A quote, a backtick and a backslash in the grantee round-trip through
	// the quoting: the line names exactly this account, and its replayed
	// REVOKE removes it.
	run(grantSQL(database, schemaTestSecond, schemaTestOddUser, []string{"SELECT"}, nil, false))
	odd := grantLines(t, client, grantPort, database, schemaTestOddUser)
	wantOdd := "GRANT SELECT ON " + db + "." + schemaIdent(schemaTestSecond) + " TO " +
		schemaIdent(schemaTestOddUser) + "@`%`"
	if len(odd) != 1 || odd[0] != wantOdd {
		t.Fatalf("SHOW GRANTS for %q = %q, want [%q]", schemaTestOddUser, odd, wantOdd)
	}
	runAll(revokeSQLForGrantLine(t, odd[0]))
	if left := grantLines(t, client, grantPort, database, schemaTestOddUser); len(left) != 0 {
		t.Fatalf("after the replayed REVOKE, SHOW GRANTS for %q still has %q", schemaTestOddUser, left)
	}
}

// TestSQL_REST_SchemaAndPrivilegeStatements_Standalone runs the SDK's
// statements on one node (raft.sm_type mvcc, which privileges need).
func TestSQL_REST_SchemaAndPrivilegeStatements_Standalone(t *testing.T) {
	adminPort, mysqlPort, _, ca := startSingleNodeWithSQLMVCC(t)
	certPath, keyPath := ca.boundAdminCert(t, t.TempDir())
	db := waitForMySQL(t, ca, certPath, keyPath, mysqlPort, adminUser)
	createSchemaTestTables(t, db)
	seedSchemaTestRows(t, db)

	client := mtlsHTTPClient(t, ca, 15*time.Second)
	assertSchemaStatements(t, client, adminPort, sqlClusterDatabase)
	assertPrivilegeStatements(t, client, adminPort, adminPort, sqlClusterDatabase)
	assertIndexStatement(t, client, adminPort, sqlClusterDatabase)
	assertIndexedSelects(t, client, adminPort, sqlClusterDatabase)
}

// TestSQL_REST_SchemaAndPrivilegeStatements_StandaloneMode runs the same
// schema and privilege statements against a node started with
// --mode standalone, whose SQL services are wired apart from the cluster
// path the test above starts.
func TestSQL_REST_SchemaAndPrivilegeStatements_StandaloneMode(t *testing.T) {
	db, restPort, ca := startStandaloneSQLNodeWithREST(t)
	createSchemaTestTables(t, db)
	seedSchemaTestRows(t, db)

	client := mtlsHTTPClient(t, ca, 15*time.Second)
	assertSchemaStatements(t, client, restPort, sqlClusterDatabase)
	assertPrivilegeStatements(t, client, restPort, restPort, sqlClusterDatabase)
	assertIndexStatement(t, client, restPort, sqlClusterDatabase)
	assertIndexedSelects(t, client, restPort, sqlClusterDatabase)
}

// TestSQL_REST_SchemaAndPrivilegeStatements_Raft runs them on a three-node
// cluster: the schema read on a follower, a grant made through the leader
// read on a follower.
func TestSQL_REST_SchemaAndPrivilegeStatements_Raft(t *testing.T) {
	c := startThreeNodeClusterWithSQL(t)
	leader := c.leaderIndex(t, 60*time.Second)
	follower := c.followerIndexes(leader)[0]
	leaderDB := c.mysql(t, leader)
	createSchemaTestTables(t, leaderDB)
	seedSchemaTestRows(t, leaderDB)

	client := mtlsHTTPClient(t, c.ca, 15*time.Second)
	assertSchemaStatements(t, client, c.nodes[follower].adminPort, sqlClusterDatabase)
	assertPrivilegeStatements(t, client, c.nodes[leader].adminPort, c.nodes[follower].adminPort, sqlClusterDatabase)
	assertIndexStatement(t, client, c.nodes[follower].adminPort, sqlClusterDatabase)
	assertIndexedSelects(t, client, c.nodes[follower].adminPort, sqlClusterDatabase)
}
