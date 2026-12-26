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
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestWriteErrorJSON_BackendIsolationConflictCarriesReason pins that the
// OD-7 refusal leaves the REST server with its reason and the typed reason
// field in its metadata, which rebuilds the error.
func TestWriteErrorJSON_BackendIsolationConflictCarriesReason(t *testing.T) {
	want := &database.BackendIsolationConflictError{
		Name: "blobs", Backend: database.BackendObjstore, Isolation: "raft",
		Reason: database.BackendIsolationKeyNamesVisibleDataOutsideRoot,
	}
	rec := httptest.NewRecorder()
	writeErrorJSON(rec, mapHTTPError(want), want)

	body := decodeErrorBody(t, rec)
	if body.Code != database.ReasonBackendIsolationConflict || body.Error != want.Error() {
		t.Fatalf("body = %+v; want code %s and the message", body, database.ReasonBackendIsolationConflict)
	}
	if body.Metadata["reason"] != string(want.Reason) {
		t.Fatalf("metadata reason = %q, want %q", body.Metadata["reason"], want.Reason)
	}
	if got := database.BackendIsolationConflictFromMetadata(body.Metadata); !reflect.DeepEqual(got, want) {
		t.Fatalf("metadata rebuilds %#v, want %#v", got, want)
	}
}
