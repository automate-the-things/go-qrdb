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
