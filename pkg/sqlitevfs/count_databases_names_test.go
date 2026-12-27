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

package sqlitevfs

import (
	"strings"
	"testing"
)

// CountDatabases counts a meta key only for a name ValidateDatabaseName
// accepts, the predicate admission's DatabaseOfKey applies: "..", ".", an
// over-long name or one with a control byte is no database. Standalone and
// over the replicated service backend.
func TestCountDatabases_CountsOnlyValidNames(t *testing.T) {
	sb, _ := newServiceBackend(t)
	for name, b := range map[string]Backend{"mvcc": newTestBackend(t), "service": sb} {
		t.Run(name, func(t *testing.T) {
			puts := map[string][]byte{}
			for _, db := range []string{"a.db", "b.db"} {
				puts[keyRoot+db+metaSuffix] = []byte("m")
			}
			for _, bad := range []string{".", "..", "ctl\x01", strings.Repeat("n", MaxDatabaseNameLen+1)} {
				if _, ok := DatabaseOfKey([]byte(keyRoot + bad + metaSuffix)); ok {
					t.Fatalf("DatabaseOfKey accepts %q", bad)
				}
				puts[keyRoot+bad+metaSuffix] = []byte("m")
			}
			if _, err := b.Commit(t.Context(), nil, puts, nil); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			n, err := CountDatabases(t.Context(), b)
			if err != nil {
				t.Fatalf("CountDatabases: %v", err)
			}
			if n != 2 {
				t.Fatalf("CountDatabases = %d, want 2 (a.db, b.db)", n)
			}
		})
	}
}
