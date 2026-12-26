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
	"context"
	"reflect"
	"testing"
	"time"
)

// dateRangeText is how the tests below write and compare a date and time.
const dateRangeText = "2006-01-02 15:04:05.000000"

// dateRangeValues are the ends of the DATETIME range, a year on each side
// that a signed 64-bit count of nanoseconds cannot hold, and both sides of
// the epoch, in ascending order.
func dateRangeValues() []time.Time {
	const fraction = 999999 * int(time.Microsecond)
	return []time.Time{
		time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1677, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, fraction, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, fraction, time.UTC),
	}
}

// dateRangeCases are range conditions on the at column of dateRangeValues,
// with the values each selects.
func dateRangeCases() map[string][]time.Time {
	v := dateRangeValues()
	return map[string][]time.Time{
		"":                         v,
		"WHERE at < '1970-01-01'":  v[:3],
		"WHERE at > '2262-12-31'":  v[4:],
		"WHERE at >= '9999-12-31'": v[5:],
		"WHERE at <= '1000-01-01'": v[:1],
		"WHERE day = '9999-12-31'": v[5:],
		"WHERE day BETWEEN '1000-01-01' AND '1677-01-01'": v[:2],
	}
}

func requireDates(t *testing.T, where string, got []string, want []time.Time) {
	t.Helper()
	text := make([]string, 0, len(want))
	for _, w := range want {
		text = append(text, w.Format(dateRangeText))
	}
	if !reflect.DeepEqual(got, text) {
		t.Errorf("SELECT %s: got %v, want %v", where, got, text)
	}
}

// TestSQL_DateRange_MySQLAndPostgreSQL writes the whole DATETIME range over
// each SQL wire into a table keyed by it, with a DATE index, and reads it back
// over the same wire: whole, and by range conditions on both columns
// (docs/sql/engineering.md, "Relational Tables").
func TestSQL_DateRange_MySQLAndPostgreSQL(t *testing.T) {
	_, mysqlPort, pgsqlPort, ca := startSingleNodeWithSQLMVCC(t)
	certPath, keyPath := ca.boundAdminCert(t, t.TempDir())
	db := waitForMySQL(t, ca, certPath, keyPath, mysqlPort, "admin")
	conn := waitForPgSQL(t, ca, certPath, keyPath, pgsqlPort, "admin")
	ctx := context.Background()

	for _, table := range []string{"dates_mysql", "dates_pgsql"} {
		if _, err := db.ExecContext(ctx, "CREATE TABLE "+table+
			" (at DATETIME(6) PRIMARY KEY, day DATE NOT NULL, INDEX idx_day (day))"); err != nil {
			t.Fatalf("CREATE TABLE %s: %v", table, err)
		}
	}

	t.Run("mysql", func(t *testing.T) {
		for _, v := range dateRangeValues() {
			if _, err := db.ExecContext(ctx, "INSERT INTO dates_mysql VALUES (?, ?)",
				v.Format(dateRangeText), v.Format(time.DateOnly)); err != nil {
				t.Fatalf("INSERT %v: %v", v, err)
			}
		}
		for where, want := range dateRangeCases() {
			rows, err := db.QueryContext(ctx, "SELECT at FROM dates_mysql "+where+" ORDER BY at")
			if err != nil {
				t.Fatalf("SELECT %s: %v", where, err)
			}
			var got []string
			for rows.Next() {
				var at string
				if err := rows.Scan(&at); err != nil {
					t.Fatalf("SELECT %s: scan: %v", where, err)
				}
				got = append(got, at)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("SELECT %s: %v", where, err)
			}
			rows.Close()
			requireDates(t, where, got, want)
		}
	})

	t.Run("postgresql", func(t *testing.T) {
		for _, v := range dateRangeValues() {
			if _, err := conn.Exec(ctx, "INSERT INTO dates_pgsql VALUES ($1, $2)",
				v.Format(dateRangeText), v.Format(time.DateOnly)); err != nil {
				t.Fatalf("INSERT %v: %v", v, err)
			}
		}
		for where, want := range dateRangeCases() {
			rows, err := conn.Query(ctx, "SELECT at FROM dates_pgsql "+where+" ORDER BY at")
			if err != nil {
				t.Fatalf("SELECT %s: %v", where, err)
			}
			var got []string
			for rows.Next() {
				var at time.Time
				if err := rows.Scan(&at); err != nil {
					t.Fatalf("SELECT %s: scan: %v", where, err)
				}
				got = append(got, at.UTC().Format(dateRangeText))
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("SELECT %s: %v", where, err)
			}
			requireDates(t, where, got, want)
		}
	})
}
