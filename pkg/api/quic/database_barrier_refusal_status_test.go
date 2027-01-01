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

package quic

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// A per-database barrier the store cannot honour is a precondition the
// caller's request does not meet, not a server fault: every transport must
// answer it as such rather than as an internal error.
func TestDatabaseBarrierRefusal_IsFailedPrecondition(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"shared store", &database.SharedStoreBarrierUnsupportedError{Name: "db", Backend: database.BackendPebble}},
		{"off data path", &database.BarrierOffDataPathError{Name: "db", ServedBy: database.ServedByRaftGroup}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := statusOf(c.err); got != wire.StatusFailedPrecondition {
				t.Errorf("status = %v, want StatusFailedPrecondition", got)
			}
		})
	}
}

// statusOf returns only the wire status mapServiceError assigns to err.
func statusOf(err error) uint16 {
	code, _ := mapServiceError(err)
	return code
}
