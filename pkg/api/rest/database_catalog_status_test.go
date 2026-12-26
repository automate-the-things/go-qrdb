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

package rest

import (
	"testing"

	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// A database-catalog refusal is the caller's condition, not a server fault:
// every transport answers a missing database as not-found (which is also how
// another tenant's database is answered), a taken name as already-exists and
// an unusable name as an invalid argument -- never as an internal error.
func TestDatabaseCatalogErrors_Status(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"missing database", &database.NotFoundError{Name: "db"}, http.StatusNotFound},
		{"name taken", &database.AlreadyExistsError{Name: "db"}, http.StatusConflict},
		{"invalid name", &database.InvalidNameError{Name: "a b"}, http.StatusBadRequest},
		{"reserved name", &database.ReservedNameError{Name: "wal"}, http.StatusBadRequest},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := mapHTTPError(c.err); got != c.want {
				t.Errorf("status = %v, want %v", got, c.want)
			}
		})
	}
}
