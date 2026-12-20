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

package moderncvfs

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// ctxReadBackend refuses a page read under a done context, as the
// replicated service backend does.
type ctxReadBackend struct {
	*sqlitevfs.MVCCBackend
}

func (b ctxReadBackend) GetAt(ctx context.Context, key []byte, rev int64) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return b.MVCCBackend.GetAt(ctx, key, rev)
}

// An open result set reads its later pages under its own statement's
// context: a second result set opened on the same connection, whose
// deadline then passes, does not fail the first one's remaining rows.
// Direct (conn.QueryContext) and prepared (stmt.QueryContext) result sets.
func TestRows_ReadUnderTheirOwnStatementContext(t *testing.T) {
	const rowCount = 400
	// query opens q's rows on conn; a prepared statement closes in t's
	// cleanup, before conn's.
	query := func(t *testing.T, ctx context.Context, conn *sql.Conn, prepared bool, q string) *sql.Rows {
		t.Helper()
		if !prepared {
			rows, err := conn.QueryContext(ctx, q)
			if err != nil {
				t.Fatalf("QueryContext %s: %v", q, err)
			}
			return rows
		}
		stmt, err := conn.PrepareContext(t.Context(), q)
		if err != nil {
			t.Fatalf("PrepareContext %s: %v", q, err)
		}
		t.Cleanup(func() { _ = stmt.Close() })
		rows, err := stmt.QueryContext(ctx)
		if err != nil {
			t.Fatalf("stmt.QueryContext %s: %v", q, err)
		}
		return rows
	}
	for _, prepared := range []bool{false, true} {
		mode := map[bool]string{false: "direct", true: "prepared"}[prepared]
		t.Run(mode, func(t *testing.T) {
			name := fmt.Sprintf("stmtctx-rows-%s.db", mode)
			setup(t, name, plainOpener(ctxReadBackend{newBackend(t)}, name))
			// Seed through another connection, so the reader's pager has
			// read none of the table's pages.
			writer := openDB(t, name, "")
			mustExec(t, writer, "create table t(a integer primary key, b blob)")
			mustExec(t, writer, fmt.Sprintf("insert into t(b) with recursive n(i) as "+
				"(select 1 union all select i+1 from n where i < %d) select randomblob(1000) from n", rowCount))

			reader := openDB(t, name, "")
			conn, err := reader.Conn(t.Context())
			if err != nil {
				t.Fatalf("Conn: %v", err)
			}
			t.Cleanup(func() { _ = conn.Close() })

			long, cancelLong := context.WithTimeout(t.Context(), time.Minute)
			defer cancelLong()
			rows1 := query(t, long, conn, prepared, "select a, b from t order by a")
			defer func() { _ = rows1.Close() }()
			if !rows1.Next() {
				t.Fatalf("rows1 has no first row: %v", rows1.Err())
			}
			n := 1

			short, cancelShort := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancelShort()
			rows2 := query(t, short, conn, prepared, "select a from t where a = 1")
			defer func() { _ = rows2.Close() }()
			<-short.Done()

			for rows1.Next() {
				n++
			}
			if err := rows1.Err(); err != nil {
				t.Fatalf("rows1 after rows2's deadline passed, at row %d: %v", n, err)
			}
			if n != rowCount {
				t.Fatalf("rows1 read %d rows, want %d", n, rowCount)
			}
		})
	}
}

// columnTypes is every column type property database/sql reads from a
// driver's rows.
func columnTypes(t *testing.T, rows *sql.Rows) []string {
	t.Helper()
	cts, err := rows.ColumnTypes()
	if err != nil {
		t.Fatalf("ColumnTypes: %v", err)
	}
	out := make([]string, len(cts))
	for i, ct := range cts {
		length, lok := ct.Length()
		nullable, nok := ct.Nullable()
		precision, scale, dok := ct.DecimalSize()
		out[i] = fmt.Sprintf("%s %s %v len=%d,%v null=%v,%v dec=%d,%d,%v",
			ct.Name(), ct.DatabaseTypeName(), ct.ScanType(), length, lok, nullable, nok, precision, scale, dok)
	}
	return out
}

// The wrapped rows report modernc's own column types, direct and prepared.
func TestRows_ColumnTypesForwardToModernc(t *testing.T) {
	const (
		schema = "create table c(i integer, r real, s varchar(10), b blob, d decimal(10,2))"
		insert = "insert into c values(1, 1.5, 'x', x'00', 2.25)"
		sel    = "select i, r, s, b, d from c"
	)
	plain, err := sql.Open(moderncDriverName, ":memory:")
	if err != nil {
		t.Fatalf("sql.Open plain: %v", err)
	}
	plain.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = plain.Close() })
	mustExec(t, plain, schema)
	mustExec(t, plain, insert)
	want := func() []string {
		rows, err := plain.QueryContext(t.Context(), sel)
		if err != nil {
			t.Fatalf("plain query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		if !rows.Next() {
			t.Fatalf("plain query has no row: %v", rows.Err())
		}
		return columnTypes(t, rows)
	}()

	const name = "stmtctx-coltypes.db"
	setup(t, name, plainOpener(newBackend(t), name))
	db := openDB(t, name, "")
	mustExec(t, db, schema)
	mustExec(t, db, insert)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	stmt, err := conn.PrepareContext(t.Context(), sel)
	if err != nil {
		t.Fatalf("PrepareContext: %v", err)
	}
	t.Cleanup(func() { _ = stmt.Close() })
	for mode, query := range map[string]func() (*sql.Rows, error){
		"direct":   func() (*sql.Rows, error) { return conn.QueryContext(t.Context(), sel) },
		"prepared": func() (*sql.Rows, error) { return stmt.QueryContext(t.Context()) },
	} {
		rows, err := query()
		if err != nil {
			t.Fatalf("%s query: %v", mode, err)
		}
		if !rows.Next() {
			t.Fatalf("%s query has no row: %v", mode, rows.Err())
		}
		got := columnTypes(t, rows)
		if err := rows.Close(); err != nil {
			t.Fatalf("%s Close: %v", mode, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s column types = %q, want modernc's %q", mode, got, want)
		}
	}
}

// bareRows implements driver.Rows and none of its optional interfaces.
type bareRows struct{ closed bool }

func (*bareRows) Columns() []string              { return []string{"a"} }
func (r *bareRows) Close() error                 { r.closed = true; return nil }
func (*bareRows) Next(dest []driver.Value) error { return io.EOF }

// Over inner rows without the optional column type interfaces, ctxRows
// answers what database/sql assumes of such a driver; Next and Close
// reinstall the rows' own context on the connection.
func TestCtxRows_BareInnerFallbacksAndContext(t *testing.T) {
	cc := &connCtx{}
	other := context.WithValue(t.Context(), ctxKey{}, "other")
	own := context.WithValue(t.Context(), ctxKey{}, "own")
	inner := &bareRows{}
	got, err := wrapRows(inner, nil)(own, cc)
	if err != nil {
		t.Fatalf("wrapRows: %v", err)
	}
	r, ok := got.(*ctxRows)
	if !ok {
		t.Fatalf("wrapRows returned %T, want *ctxRows", got)
	}
	if name := r.ColumnTypeDatabaseTypeName(0); name != "" {
		t.Fatalf("ColumnTypeDatabaseTypeName = %q, want empty", name)
	}
	if n, ok := r.ColumnTypeLength(0); n != 0 || ok {
		t.Fatalf("ColumnTypeLength = %d, %v, want 0, false", n, ok)
	}
	if n, ok := r.ColumnTypeNullable(0); n || ok {
		t.Fatalf("ColumnTypeNullable = %v, %v, want false, false", n, ok)
	}
	if p, s, ok := r.ColumnTypePrecisionScale(0); p != 0 || s != 0 || ok {
		t.Fatalf("ColumnTypePrecisionScale = %d, %d, %v, want 0, 0, false", p, s, ok)
	}
	if st := r.ColumnTypeScanType(0); st != reflect.TypeFor[any]() {
		t.Fatalf("ColumnTypeScanType = %v, want interface {}", st)
	}
	if cols := r.Columns(); !slices.Equal(cols, []string{"a"}) {
		t.Fatalf("Columns = %q", cols)
	}
	for op, call := range map[string]func() error{
		"Next":  func() error { return r.Next(nil) },
		"Close": r.Close,
	} {
		cc.set(other)
		if err := call(); err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("%s: %v", op, err)
		}
		if v := cc.get().Value(ctxKey{}); v != "own" {
			t.Fatalf("after %s the connection's context is %v, want own", op, v)
		}
	}
	if !inner.closed {
		t.Fatal("Close did not close the inner rows")
	}

	// An error or nil rows from the inner query passes through unwrapped.
	if rows, err := wrapRows(nil, io.ErrUnexpectedEOF)(own, cc); rows != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("wrapRows of an error = %v, %v", rows, err)
	}
	if rows, err := wrapRows(nil, nil)(own, cc); rows != nil || err != nil {
		t.Fatalf("wrapRows of nil rows = %v, %v", rows, err)
	}
}
