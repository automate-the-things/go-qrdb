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

package main

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestSQLiteCmd_MemoryNameRefused proves the CLI refuses SQLite's reserved
// in-memory name: opened as "file::memory:" it would bypass the qrdb VFS, the
// command would report success, and every write would be lost on exit.
func TestSQLiteCmd_MemoryNameRefused(t *testing.T) {
	c, root := newSQLiteTestServer(t)
	for _, args := range [][]string{
		{"sqlite", "exec", ":memory:", "CREATE TABLE t (id INTEGER PRIMARY KEY)"},
		{"sqlite", "query", ":memory:", "SELECT 1"},
	} {
		_, err := executeCommand(root(), args...)
		var memErr *SQLiteMemoryNameError
		if !errors.As(err, &memErr) {
			t.Fatalf("%v: err = %v, want SQLiteMemoryNameError", args[:3], err)
		}
	}
	key, err := sqlitevfs.MetaKey(":memory:")
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	resp, err := c.MVCC().Range(t.Context(), key, append(append([]byte(nil), key...), 0), transport.RangeOptions{Limit: 1})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if len(resp.Kvs) != 0 {
		t.Fatal("a meta record exists under :memory:")
	}
}
