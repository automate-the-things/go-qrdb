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

//go:build qrdb_pgsql

package pgsql

import "testing"

// The configured default SQL database is shared with every tenant only when
// the server is told so; the name alone shares nothing.
func TestWithSharedDefaultDatabase(t *testing.T) {
	shared := NewServer(nil, nil, "127.0.0.1:0", WithDatabaseName("qrdb"), WithSharedDefaultDatabase("qrdb"))
	if shared.sharedDefaultDB != "qrdb" || shared.dbName != "qrdb" {
		t.Fatalf("shared = %q (name %q), want qrdb", shared.sharedDefaultDB, shared.dbName)
	}
	named := NewServer(nil, nil, "127.0.0.1:0", WithDatabaseName("qrdb"))
	if named.sharedDefaultDB != "" {
		t.Fatalf("a name alone shared %q", named.sharedDefaultDB)
	}
}
