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

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	sdksqlitevfs "github.com/jeremyhahn/go-qrdb/sdk/go/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/sdk/go/standalone"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newSQLiteTestServer starts an in-memory standalone server and returns its
// client with a root command connected to it.
func newSQLiteTestServer(t *testing.T) (*sdk.Client, func() *cobra.Command) {
	t.Helper()
	ctx := context.Background()
	srv, err := standalone.NewServer(ctx, &standalone.ServerConfig{Backend: database.BackendMemory, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("standalone.NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(ctx) })
	c := srv.Client()
	saved := clientTransport
	t.Cleanup(func() { clientTransport = saved })
	clientTransport = transportEmbedded
	root := func() *cobra.Command {
		r := newRootCmd()
		r.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
			format, _ := cmd.Root().PersistentFlags().GetString("output")
			if err := validateOutputFormat(format); err != nil {
				return err
			}
			outputFormat = format
			client = c
			return nil
		}
		return r
	}
	return c, root
}

// runSQLite runs one qrdb command and fails the test on an error.
func runSQLite(t *testing.T, root func() *cobra.Command, args ...string) string {
	t.Helper()
	out, err := executeCommand(root(), args...)
	if err != nil {
		t.Fatalf("qrdb %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

// queryNames returns the name column of table t of db, in id order.
func queryNames(t *testing.T, root func() *cobra.Command, db string) []string {
	t.Helper()
	out := runSQLite(t, root, "--output", "json", "sqlite", "query", db, "SELECT name FROM t ORDER BY id")
	var res sqliteQueryOutput
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("query output %q: %v", out, err)
	}
	if len(res.Columns) != 1 || res.Columns[0] != "name" {
		t.Fatalf("query output %q: columns = %v, want [name]", out, res.Columns)
	}
	names := make([]string, 0, len(res.Rows))
	for _, r := range res.Rows {
		s, _ := r[0].(string)
		names = append(names, s)
	}
	return names
}

func exitCode(err error) (int, bool) {
	var ec interface{ ExitCode() int }
	if errors.As(err, &ec) {
		return ec.ExitCode(), true
	}
	return 0, false
}

func TestSQLiteCmd_ExecThenQuery(t *testing.T) {
	_, root := newSQLiteTestServer(t)
	runSQLite(t, root, "sqlite", "exec", "app", "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	out := runSQLite(t, root, "sqlite", "exec", "app", "INSERT INTO t (name) VALUES ('alice'), ('bob')")
	if !strings.Contains(out, "2 rows affected") {
		t.Fatalf("exec output = %q, want 2 rows affected", out)
	}
	out = runSQLite(t, root, "--output", "json", "sqlite", "exec", "app", "UPDATE t SET name = 'carol' WHERE id = 2", "--concurrency", "optimistic")
	var affected map[string]int64
	if err := json.Unmarshal([]byte(out), &affected); err != nil || affected["rows_affected"] != 1 {
		t.Fatalf("exec json output = %q (%v), want rows_affected 1", out, err)
	}
	if got := strings.Join(queryNames(t, root, "app"), ","); got != "alice,carol" {
		t.Fatalf("names = %s, want alice,carol", got)
	}
	out = runSQLite(t, root, "sqlite", "query", "app", "SELECT id, name FROM t ORDER BY id")
	if !strings.Contains(out, "alice") || !strings.Contains(out, "carol") || !strings.Contains(strings.ToUpper(out), "NAME") {
		t.Fatalf("table output = %q, want the header and both rows", out)
	}
}

// TestSQLiteCmd_QueryBlobRoundTrips proves a BLOB cell that is not valid
// UTF-8 survives json and yaml output byte for byte (base64), and prints as
// a hex literal in a table.
func TestSQLiteCmd_QueryBlobRoundTrips(t *testing.T) {
	_, root := newSQLiteTestServer(t)
	want := []byte{0xFF, 0x80}
	const stmt = "SELECT X'FF80' AS data"
	out := runSQLite(t, root, "--output", "json", "sqlite", "query", "app", stmt)
	var jres struct{ Rows [][][]byte }
	if err := json.Unmarshal([]byte(out), &jres); err != nil {
		t.Fatalf("json output %q: %v", out, err)
	}
	if len(jres.Rows) != 1 || len(jres.Rows[0]) != 1 || !bytes.Equal(jres.Rows[0][0], want) {
		t.Fatalf("json output %q decodes to %v, want data %x", out, jres.Rows, want)
	}
	out = runSQLite(t, root, "--output", "yaml", "sqlite", "query", "app", stmt)
	var yres struct {
		Rows [][]string `yaml:"rows"`
	}
	if err := gocodecyaml.New[struct {
		Rows [][]string `yaml:"rows"`
	}]().Unmarshal([]byte(out), &yres); err != nil {
		t.Fatalf("yaml output %q: %v", out, err)
	}
	if len(yres.Rows) != 1 || len(yres.Rows[0]) != 1 {
		t.Fatalf("yaml output %q: rows = %v, want one row of one cell", out, yres.Rows)
	}
	got, err := base64.StdEncoding.DecodeString(yres.Rows[0][0])
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("yaml output %q decodes to %x (%v), want %x", out, got, err, want)
	}
	out = runSQLite(t, root, "sqlite", "query", "app", stmt)
	if !strings.Contains(out, "X'FF80'") {
		t.Fatalf("table output = %q, want the blob as X'FF80'", out)
	}
}

// TestSQLiteCmd_QueryDuplicateColumnsKeepEveryCell proves json and yaml
// output keep both cells of two columns that share a name.
func TestSQLiteCmd_QueryDuplicateColumnsKeepEveryCell(t *testing.T) {
	_, root := newSQLiteTestServer(t)
	const stmt = "SELECT 1 AS x, 2 AS x"
	for _, format := range []string{"json", "yaml"} {
		out := runSQLite(t, root, "--output", format, "sqlite", "query", "app", stmt)
		var res sqliteQueryOutput
		var err error
		if format == "json" {
			err = json.Unmarshal([]byte(out), &res)
		} else {
			err = gocodecyaml.New[sqliteQueryOutput]().Unmarshal([]byte(out), &res)
		}
		if err != nil {
			t.Fatalf("%s output %q: %v", format, out, err)
		}
		if got := strings.Join(res.Columns, ","); got != "x,x" {
			t.Fatalf("%s columns = %q, want x,x", format, got)
		}
		if got := fmt.Sprint(res.Rows); got != "[[1 2]]" {
			t.Fatalf("%s rows = %s, want [[1 2]]", format, got)
		}
	}
}

func TestSQLiteCmd_RefusesBadArguments(t *testing.T) {
	_, root := newSQLiteTestServer(t)
	cases := [][]string{
		{"sqlite", "exec", "app", "SELECT 1", "--concurrency", "pessimistic"},
		{"sqlite", "exec", "app", "SELECT 1", "--stage-threshold", "-1"},
		{"sqlite", "exec", "bad/name", "SELECT 1"},
		{"sqlite", "restore", "bad/name", "--revision", "1"},
		{"sqlite", "restore", "app"},
	}
	for _, args := range cases {
		if out, err := executeCommand(root(), args...); err == nil {
			t.Errorf("qrdb %s succeeded (%q), want an error", strings.Join(args, " "), out)
		}
	}
}

func TestSQLiteCmd_BusyExitCode(t *testing.T) {
	c, root := newSQLiteTestServer(t)
	runSQLite(t, root, "sqlite", "exec", "app", "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	key, err := sqlitevfs.WriterLockKey("app")
	if err != nil {
		t.Fatalf("WriterLockKey: %v", err)
	}
	if _, err := c.Lock().LockTryLock(t.Context(), &transport.LockAcquireRequest{Key: key, HolderID: "another-writer", TTL: 30}); err != nil {
		t.Fatalf("hold the writer lock: %v", err)
	}
	out, err := executeCommand(root(), "sqlite", "exec", "app", "INSERT INTO t (name) VALUES ('alice')")
	var busy *SQLiteBusyError
	if !errors.As(err, &busy) || busy.DB != "app" {
		t.Fatalf("exec while another writer holds the lock = %v (%q), want SQLiteBusyError for app", err, out)
	}
	if code, ok := exitCode(err); !ok || code != 5 {
		t.Fatalf("exit code = %d, %v; want 5", code, ok)
	}
	if got := queryNames(t, root, "app"); len(got) != 0 {
		t.Fatalf("names after the refused insert = %v, want none", got)
	}
}

// failingTxnClient refuses every transaction with err.
type failingTxnClient struct {
	transport.TransactionClient
	err error
}

func (f failingTxnClient) ExecuteTransaction(context.Context, *transport.TransactionRequest, ...transport.WriteOption) (*transport.TransactionResponse, error) {
	return nil, f.err
}

func TestSQLiteCmd_FullExitCode(t *testing.T) {
	_, root := newSQLiteTestServer(t)
	ex := &quota.ExceededError{TenantID: "tenant-a", Resource: quota.ResourceStorageBytes, Current: 100, Limit: 64}
	refusal := &transport.RequestError{
		Method:     "grpc",
		StatusCode: 8,
		Reason:     quota.ReasonQuotaExceeded,
		Metadata:   ex.Metadata(),
		Err:        errors.New(ex.Error()),
	}
	saved := sqliteBackend
	sqliteBackend = func() (sqlitevfs.Backend, error) {
		return sdksqlitevfs.NewBackend(client.MVCC(), failingTxnClient{TransactionClient: client.Transaction(), err: refusal})
	}
	t.Cleanup(func() { sqliteBackend = saved })
	out, err := executeCommand(root(), "sqlite", "exec", "app", "CREATE TABLE t (id INTEGER PRIMARY KEY)", "--concurrency", "optimistic")
	var full *SQLiteFullError
	if !errors.As(err, &full) || full.DB != "app" {
		t.Fatalf("exec past the quota = %v (%q), want SQLiteFullError for app", err, out)
	}
	if code, ok := exitCode(err); !ok || code != 13 {
		t.Fatalf("exit code = %d, %v; want 13", code, ok)
	}
}

func TestSQLiteCmd_RestoreToRevision(t *testing.T) {
	c, root := newSQLiteTestServer(t)
	runSQLite(t, root, "sqlite", "exec", "app", "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	runSQLite(t, root, "sqlite", "exec", "app", "INSERT INTO t (name) VALUES ('alice')")
	rev, err := c.MVCC().CurrentRevision(t.Context())
	if err != nil {
		t.Fatalf("CurrentRevision: %v", err)
	}
	runSQLite(t, root, "sqlite", "exec", "app", "INSERT INTO t (name) VALUES ('bob')")
	if got := strings.Join(queryNames(t, root, "app"), ","); got != "alice,bob" {
		t.Fatalf("names before restore = %s, want alice,bob", got)
	}
	runSQLite(t, root, "sqlite", "restore", "app", "--revision", strconv.FormatInt(rev, 10), "--dry-run")
	if got := strings.Join(queryNames(t, root, "app"), ","); got != "alice,bob" {
		t.Fatalf("names after a dry run = %s, want alice,bob", got)
	}
	runSQLite(t, root, "sqlite", "restore", "app", "--revision", strconv.FormatInt(rev, 10))
	if got := strings.Join(queryNames(t, root, "app"), ","); got != "alice" {
		t.Fatalf("names after restore = %s, want alice", got)
	}
}

func TestSQLiteCmd_RefusesREST(t *testing.T) {
	c, root := newSQLiteTestServer(t)
	saved := clientTransport
	t.Cleanup(func() { clientTransport = saved })
	before, err := c.MVCC().CurrentRevision(t.Context())
	if err != nil {
		t.Fatalf("CurrentRevision: %v", err)
	}
	for _, tr := range []string{transportREST, transportMCP} {
		clientTransport = tr
		for _, args := range [][]string{
			{"sqlite", "exec", "app", "CREATE TABLE t (id INTEGER PRIMARY KEY)"},
			{"sqlite", "query", "app", "SELECT 1"},
			{"sqlite", "restore", "app", "--revision", "1"},
		} {
			out, err := executeCommand(root(), args...)
			if err == nil || !strings.Contains(err.Error(), "the "+tr+" transport") {
				t.Fatalf("qrdb %s over %s: err = %v (%s), want a refusal naming %s", strings.Join(args, " "), tr, err, out, tr)
			}
		}
	}
	after, err := c.MVCC().CurrentRevision(t.Context())
	if err != nil {
		t.Fatalf("CurrentRevision: %v", err)
	}
	if after != before {
		t.Fatalf("revision moved from %d to %d, want nothing written over REST or MCP", before, after)
	}
}

func TestSQLiteCmd_NameReachesOpenerUnchanged(t *testing.T) {
	c, root := newSQLiteTestServer(t)
	hasMeta := func(db string) bool {
		t.Helper()
		key, err := sqlitevfs.MetaKey(db)
		if err != nil {
			t.Fatalf("MetaKey(%q): %v", db, err)
		}
		resp, err := c.MVCC().Range(t.Context(), key, append(append([]byte(nil), key...), 0), transport.RangeOptions{Limit: 1})
		if err != nil {
			t.Fatalf("Range(%q): %v", key, err)
		}
		return len(resp.Kvs) == 1
	}
	runSQLite(t, root, "sqlite", "exec", "app", "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
	runSQLite(t, root, "sqlite", "exec", "app", "INSERT INTO t (name) VALUES ('alice')")
	for _, name := range []string{"a%61pp", "app#x"} {
		runSQLite(t, root, "sqlite", "exec", name, "CREATE TABLE u (id INTEGER PRIMARY KEY)")
		if !hasMeta(name) {
			t.Fatalf("no meta record under %q, want the database stored under its own name", name)
		}
		if _, err := executeCommand(root(), "sqlite", "query", name, "SELECT name FROM t"); err == nil {
			t.Fatalf("query on %q read the table of app, want its own database", name)
		}
	}
	if got := strings.Join(queryNames(t, root, "app"), ","); got != "alice" {
		t.Fatalf("names in app = %s, want alice", got)
	}
	if hasMeta("x") || hasMeta("a") {
		t.Fatal("a meta record exists under a truncated name")
	}
}
