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
