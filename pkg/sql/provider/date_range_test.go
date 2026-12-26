//go:build qrdb_sql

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

package provider

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/catalog"
)

// datesAsText renders column 0 of rows, each a time.Time, for comparison.
func datesAsText(t *testing.T, rows []sqle.Row) []string {
	t.Helper()
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		at, ok := row[0].(time.Time)
		require.True(t, ok, "column 0 is %T", row[0])
		out = append(out, at.Format("2006-01-02 15:04:05.000000"))
	}
	return out
}

// TestDateRange_EveryPosition writes the ends of the DATETIME range, both
// sides of the epoch and the years a nanosecond count cannot hold as a plain
// value, as a primary key and as an index entry, and reads them back by
// value and by range.
func TestDateRange_EveryPosition(t *testing.T) {
	dates := []string{
		"1000-01-01 00:00:00.000000",
		"1677-01-01 00:00:00.000000",
		"1969-12-31 23:59:59.999999",
		"1970-01-01 00:00:00.000000",
		"2263-01-01 00:00:00.000000",
		"9999-12-31 23:59:59.999999",
	}
	for name, create := range map[string]string{
		"value":       "CREATE TABLE d (at DATETIME(6), id INT PRIMARY KEY)",
		"primary key": "CREATE TABLE d (at DATETIME(6) PRIMARY KEY, id INT)",
		"index":       "CREATE TABLE d (at DATETIME(6), id INT PRIMARY KEY, INDEX idx_at (at))",
		"unique":      "CREATE TABLE d (at DATETIME(6), id INT PRIMARY KEY, UNIQUE INDEX idx_at (at))",
	} {
		t.Run(name, func(t *testing.T) {
			prov := newDDLHarness().newDDLProvider("shop")
			mustExecQuery(t, prov, "shop", create)
			// Last first, so the order read back is not the order written.
			for i := len(dates) - 1; i >= 0; i-- {
				mustExecQuery(t, prov, "shop", "INSERT INTO d (id, at) VALUES ("+string(rune('1'+i))+", '"+dates[i]+"')")
			}
			query := func(where string) []string {
				_, rows := mustExecQuery(t, prov, "shop", "SELECT at FROM d "+where+" ORDER BY at")
				return datesAsText(t, rows)
			}
			assert.Equal(t, dates, query(""))
			for _, d := range dates {
				assert.Equal(t, []string{d}, query("WHERE at = '"+d+"'"))
			}
			assert.Equal(t, dates[:3], query("WHERE at < '1970-01-01'"))
			assert.Equal(t, dates[4:], query("WHERE at > '2262-12-31'"))
			assert.Equal(t, dates[1:5], query("WHERE at BETWEEN '1600-01-01' AND '9999-01-01'"))
		})
	}
}

// TestDateRange_AcrossTheFeatureActivation follows one table over a rolling
// upgrade. Until the feature is active the table holds the previous release's
// nanoseconds: a date in their range works through its index, one outside it
// is refused with nothing stored. Once active, the table is refused, and
// dropping and creating it again gives the full range.
func TestDateRange_AcrossTheFeatureActivation(t *testing.T) {
	h := newDDLHarness()
	var active atomic.Bool
	tables := service.NewTableService(h.store, h.store, h.txnSvc, h.seqSvc,
		service.WithReclaimIndex(h.txnSvc, service.StorePlacementShared, "harness"),
		service.WithTableLayoutGate(service.TableLayoutGate{Active: active.Load}))
	h.registry.(*fakeRelationalRegistry).tableSvcFn = func(string, string) (service.TableServicer, error) { return tables, nil }
	prov := h.newDDLProvider("shop")
	const create = "CREATE TABLE users (id INT PRIMARY KEY, at DATETIME(6), note VARCHAR(16), INDEX idx_at (at))"

	mustExecQuery(t, prov, "shop", create)
	mustExecQuery(t, prov, "shop", "INSERT INTO users VALUES (1, '2024-05-01 12:00:00.123456', 'a')")
	before, err := h.kvSvc.Scan(context.Background(), "__")
	require.NoError(t, err)
	_, _, err = execQuery(prov, "shop", "INSERT INTO users VALUES (2, '9999-12-31', 'b')")
	var outOfRange *catalog.TimeOutOfRangeError
	require.ErrorAs(t, sqle.UnwrapError(err), &outOfRange)
	after, err := h.kvSvc.Scan(context.Background(), "__")
	require.NoError(t, err)
	assert.Equal(t, before, after, "a refused date stores nothing")

	// A rewrite re-encodes the rows in the table's own format.
	mustExecQuery(t, prov, "shop", "ALTER TABLE users DROP COLUMN note")
	_, rows := mustExecQuery(t, prov, "shop", "SELECT at FROM users WHERE at = '2024-05-01 12:00:00.123456'")
	assert.Equal(t, []string{"2024-05-01 12:00:00.123456"}, datesAsText(t, rows))

	active.Store(true)
	for _, query := range []string{
		"SELECT * FROM users",
		"SELECT id FROM users WHERE at = '2024-05-01 12:00:00.123456'",
		"INSERT INTO users VALUES (3, '2024-05-02')",
	} {
		_, rows, err := execQuery(prov, "shop", query)
		assert.Empty(t, rows)
		requireLayoutRefusal(t, err)
	}
	mustExecQuery(t, prov, "shop", "DROP TABLE users")
	sweepPastQuiescence(t, h)
	mustExecQuery(t, prov, "shop", create)
	mustExecQuery(t, prov, "shop", "INSERT INTO users VALUES (2, '9999-12-31', 'b')")
	_, rows = mustExecQuery(t, prov, "shop", "SELECT at FROM users WHERE at > '2262-12-31'")
	assert.Equal(t, []string{"9999-12-31 00:00:00.000000"}, datesAsText(t, rows))
}

// TestCreateTable_PendingActivationIsRetryable proves the client is told to
// send again a CREATE TABLE that waited in vain for the current table layout,
// and that the typed cause survives for the transports that classify it.
func TestCreateTable_PendingActivationIsRetryable(t *testing.T) {
	h := newDDLHarness()
	pending := &feature.NotActiveError{Feature: featuregate.SQLDateMicroseconds}
	tables := service.NewTableService(h.store, h.store, h.txnSvc, h.seqSvc,
		service.WithTableLayoutGate(service.TableLayoutGate{
			Active: func() bool { return false },
			Await:  func(context.Context) (bool, error) { return false, pending },
		}))
	h.registry.(*fakeRelationalRegistry).tableSvcFn = func(string, string) (service.TableServicer, error) { return tables, nil }

	_, _, err := execQuery(h.newDDLProvider("shop"), "shop", "CREATE TABLE users (id INT PRIMARY KEY, at DATETIME(6))")
	require.Error(t, err)
	assert.Equal(t, 1213, sqle.CastSQLError(err).Num)
	assert.Equal(t, "40001", sqle.CastSQLError(err).State)
	var notActive *feature.NotActiveError
	require.True(t, service.AsCause(err, &notActive), "cause of %v", err)
	assert.Same(t, pending, notActive)
}
