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

package grpc

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestMapServiceError_TableLayoutUnsupportedIsFailedPrecondition pins the
// gRPC classification -- which the Unix socket and MCP transports reuse --
// of a table created by v0.20.0 through v0.21.0.
func TestMapServiceError_TableLayoutUnsupportedIsFailedPrecondition(t *testing.T) {
	layout := &service.TableLayoutUnsupportedError{Database: "shop", Name: "users", TableID: 7}
	for name, err := range map[string]error{
		"sql engine": &service.SQLExecutionError{Err: layoutSQLError{}},
		"bare":       layout,
		"read":       &service.ReadError{Err: layout},
	} {
		if got := status.Code(mapServiceError(err)); got != codes.FailedPrecondition {
			t.Errorf("%s: mapServiceError = %v, want FailedPrecondition", name, got)
		}
		if got := ServiceErrorCode(err); got != codes.FailedPrecondition {
			t.Errorf("%s: ServiceErrorCode = %v, want FailedPrecondition", name, got)
		}
	}
}

// layoutSQLError is the SQL engine's rendering of the layout refusal: a
// numbered error carrying TableLayoutUnsupportedSQLCode, as the MySQL engine
// shapes it.
type layoutSQLError struct{}

func (layoutSQLError) Error() string { return "table shop/users: drop the table and re-create it" }
func (layoutSQLError) Number() int   { return service.TableLayoutUnsupportedSQLCode }
