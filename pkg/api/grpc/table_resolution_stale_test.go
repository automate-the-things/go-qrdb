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

// TestMapServiceError_TableResolutionStaleIsAborted pins the gRPC
// classification -- which the Unix socket and MCP transports reuse -- of a
// statement that outlived its table resolution: Aborted, retry the
// operation, never Internal.
func TestMapServiceError_TableResolutionStaleIsAborted(t *testing.T) {
	for name, err := range staleResolutionErrors() {
		if got := status.Code(mapServiceError(err)); got != codes.Aborted {
			t.Errorf("%s: mapServiceError = %v, want Aborted", name, got)
		}
		if got := ServiceErrorCode(err); got != codes.Aborted {
			t.Errorf("%s: ServiceErrorCode = %v, want Aborted", name, got)
		}
	}
}

// staleResolutionErrors is every shape a stale table resolution reaches a
// transport in: bare, wrapped by a read, and -- under a qrdb_sql build --
// as the SQL engine's serialization failure (whose cause is reachable only
// through Cause()) inside a SQL execution failure. sqlEngineStaleResolutionErrors
// supplies the latter two only when the SQL engine is compiled in; see
// table_resolution_stale_sql_test.go and its !qrdb_sql counterpart.
func staleResolutionErrors() map[string]error {
	generation := &service.TableGenerationStaleError{Database: "shop", Name: "orders", Expected: 0, Actual: 1}
	definition := &service.TableDefinitionStaleError{Database: "shop", Name: "orders", Reason: "index idx_sku was dropped"}
	errs := map[string]error{
		"generation": generation,
		"definition": definition,
		"read":       &service.ReadError{Err: generation},
	}
	for name, err := range sqlEngineStaleResolutionErrors(generation, definition) {
		errs[name] = err
	}
	return errs
}
