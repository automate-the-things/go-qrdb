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

package sqlitevfs_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs/moderncvfs"
)

// TestIntegrityCheckRangeCallsWithinBatchBound runs PRAGMA integrity_check
// on a fresh connection to a database of some thousands of pages over a
// ServiceBackend, where each Range is a round trip to the server, and
// counts the backend's reads. Every page is read once, in batches of
// ReadAheadBytes, so the Range calls stay near pages/batch: a read-ahead
// that brings back pages the transaction already holds, or one page at a
// time, is what stalled the CLI's integrity_check (#2264).
func TestIntegrityCheckRangeCallsWithinBatchBound(t *testing.T) {
	sb, take := sqlitevfs.NewCountingServiceBackend(t)
	store, err := sqlitevfs.NewStore(sb, "big.db", sqlitevfs.WithOptimistic())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := moderncvfs.Register(func(_ context.Context, name string, _ url.Values) (*sqlitevfs.Store, error) {
		if name != "big.db" {
			return nil, fmt.Errorf("no database %q", name)
		}
		return store, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(func() {
		if err := moderncvfs.Unregister(); err != nil {
			t.Errorf("Unregister: %v", err)
		}
	})

	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open(moderncvfs.DriverName, "file:big.db?vfs=qrdb")
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		db.SetMaxOpenConns(1)
		return db
	}
	db := open()
	for _, q := range []string{
		// The integration test's staged database: rows of a page of
		// blob each, so every row has an overflow page, a third of them
		// deleted, then a VACUUM.
		"create table s(id integer primary key, data blob)",
		insertBlobs(512),
		insertBlobs(512),
		insertBlobs(1400),
		"delete from s where id % 3 = 0",
		"vacuum",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var pages, pageSize int
	if err := db.QueryRow("pragma page_count").Scan(&pages); err != nil {
		t.Fatalf("page_count: %v", err)
	}
	if err := db.QueryRow("pragma page_size").Scan(&pageSize); err != nil {
		t.Fatalf("page_size: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	db = open()
	t.Cleanup(func() { _ = db.Close() })
	take()
	var result string
	if err := db.QueryRow("pragma integrity_check").Scan(&result); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if result != "ok" {
		t.Fatalf("integrity_check = %q, want ok", result)
	}
	calls := take()

	batch := sqlitevfs.ReadAheadBytes / pageSize
	// Every page in a batch of its own neighbours, with room for the
	// batches the b-trees' boundaries cut short.
	bound := 2 * (pages/batch + 1)
	t.Logf("integrity_check of %d pages of %d bytes: %d Range and %d GetAtRevision calls (batch %d pages, bound %d)",
		pages, pageSize, calls.Ranges, calls.Gets, batch, bound)
	if calls.Ranges+calls.Gets > bound {
		t.Fatalf("integrity_check of %d pages made %d Range and %d GetAtRevision calls, want at most %d in all (batches of %d pages)",
			pages, calls.Ranges, calls.Gets, bound, batch)
	}
}

// insertBlobs is an insert of n rows of a page-sized zero blob into s.
func insertBlobs(n int) string {
	return fmt.Sprintf("insert into s(data) with recursive c(i) as (select 1 union all select i + 1 from c where i < %d) select zeroblob(4096) from c", n)
}
