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
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestMapHTTPError_TableLayoutUnsupportedIsPreconditionFailed pins the REST
// classification of a table created by v0.20.0 through v0.21.0: 412, bare
// and wrapped in a SQL execution failure alike -- never a 500.
func TestMapHTTPError_TableLayoutUnsupportedIsPreconditionFailed(t *testing.T) {
	layout := &service.TableLayoutUnsupportedError{Database: "shop", Name: "users", TableID: 7}
	for name, err := range map[string]error{
		"sql engine": &service.SQLExecutionError{Err: layoutSQLError{}},
		"bare":       layout,
		"wrapped":    &service.SQLExecutionError{Err: layout},
		"read":       &service.ReadError{Err: layout},
	} {
		if got := mapHTTPError(err); got != http.StatusPreconditionFailed {
			t.Errorf("%s: mapHTTPError = %d, want %d", name, got, http.StatusPreconditionFailed)
		}
	}
}

// layoutSQLError is the SQL engine's rendering of the layout refusal: a
// numbered error carrying TableLayoutUnsupportedSQLCode, as the MySQL engine
// shapes it.
type layoutSQLError struct{}

func (layoutSQLError) Error() string { return "table shop/users: drop the table and re-create it" }
func (layoutSQLError) Number() int   { return service.TableLayoutUnsupportedSQLCode }
