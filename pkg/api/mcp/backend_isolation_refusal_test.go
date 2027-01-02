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

package mcp

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestClassifiedToolError_BackendIsolationConflictCarriesReason pins that
// the OD-7 refusal leaves the MCP server with its reason and the typed
// reason field in its metadata, which rebuilds the error. The tool handlers
// wrap the outcome in a ToolError, so the test does too.
func TestClassifiedToolError_BackendIsolationConflictCarriesReason(t *testing.T) {
	want := &database.BackendIsolationConflictError{
		Name: "blobs", Backend: database.BackendObjstore, Isolation: "barrier",
		Reason: database.BackendIsolationNotSealedUnderTenantKey,
	}
	err := &ToolError{Tool: "qrdb_database_create", Err: want}
	payload, ok := wire.DecodeErrorPayload(classifiedToolError(err.Tool, err).StructuredContent)
	if !ok || payload.Reason != database.ReasonBackendIsolationConflict {
		t.Fatalf("payload = %+v (ok %v), want the %s refusal", payload, ok, database.ReasonBackendIsolationConflict)
	}
	if payload.Metadata["reason"] != string(want.Reason) {
		t.Fatalf("metadata reason = %q, want %q", payload.Metadata["reason"], want.Reason)
	}
	if got := database.BackendIsolationConflictFromMetadata(payload.Metadata); !reflect.DeepEqual(got, want) {
		t.Fatalf("metadata rebuilds %#v, want %#v", got, want)
	}
}
