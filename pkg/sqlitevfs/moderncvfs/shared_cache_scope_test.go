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

package moderncvfs

import (
	"context"
	"database/sql"
	"net/url"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// scopedOpener routes an open to the page store of the tenant scope its
// "tenant" parameter names, as a server's Opener routes by scope.
func scopedOpener(t *testing.T, name string) {
	t.Helper()
	scopes := map[string]openFn{
		"a": plainOpener(newBackend(t), name),
		"b": plainOpener(newBackend(t), name),
	}
	setup(t, name, func(params url.Values) (*sqlitevfs.Store, error) {
		open, ok := scopes[params.Get("tenant")]
		if !ok {
			return nil, errNilOpener
		}
		return open(params)
	})
}

func readOwner(t *testing.T, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, table string) string {
	t.Helper()
	var owner string
	var n int
	if err := db.QueryRowContext(t.Context(), "select max(owner), count(*) from "+table).Scan(&owner, &n); err != nil {
		t.Fatalf("read %s: %v", table, err)
	}
	if n != 1 {
		t.Fatalf("%s has %d rows, want the scope's one row", table, n)
	}
	return owner
}

// Two tenant scopes open the same database name in one process with
// shared cache on: each reads only its own page store, through a direct
// open and through ATTACH.
func TestSharedCache_TwoTenantScopesSameNameStayIsolated(t *testing.T) {
	const name = "shared-cache-scope.db"
	scopedOpener(t, name)

	a := openDB(t, name, "&mode=rwc&cache=shared&tenant=a")
	mustExec(t, a, "create table t(owner text)")
	mustExec(t, a, "insert into t values ('a')")

	b := openDB(t, name, "&mode=rwc&cache=shared&tenant=b")
	mustExec(t, b, "create table t(owner text)")
	mustExec(t, b, "insert into t values ('b')")

	if got := readOwner(t, a, "t"); got != "a" {
		t.Fatalf("tenant a reads owner %q, want a", got)
	}
	if got := readOwner(t, b, "t"); got != "b" {
		t.Fatalf("tenant b reads owner %q, want b", got)
	}

	// ATTACH of the other scope's database under the same name, shared
	// cache asked for in the ATTACH URI itself.
	c, err := a.Conn(t.Context())
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = c.Close() }()
	connExec(t, c, "attach 'file:"+name+"?vfs="+VFSName+"&mode=rw&cache=shared&tenant=b' as other")
	if got := readOwner(t, c, "other.t"); got != "b" {
		t.Fatalf("attached tenant b reads owner %q, want b", got)
	}
	if got := readOwner(t, c, "main.t"); got != "a" {
		t.Fatalf("tenant a after the attach reads owner %q, want a", got)
	}
}
