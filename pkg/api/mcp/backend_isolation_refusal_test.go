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
