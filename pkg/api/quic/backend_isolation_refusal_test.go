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

package quic

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestErrorPayloadOf_BackendIsolationConflictCarriesReason pins that the
// OD-7 refusal leaves the QUIC server with its reason and the typed reason
// field in its metadata, which rebuilds the error.
func TestErrorPayloadOf_BackendIsolationConflictCarriesReason(t *testing.T) {
	want := &database.BackendIsolationConflictError{
		Name: "blobs", Backend: database.BackendFile, Isolation: "volume",
		Reason: database.BackendIsolationKeyNamesVisible,
	}
	info := errorPayloadOf(want).Info
	if info == nil || info.Domain != transport.RefusalDomain || info.Reason != database.ReasonBackendIsolationConflict {
		t.Fatalf("error frame info = %+v, want the %s refusal", info, database.ReasonBackendIsolationConflict)
	}
	if info.Metadata["reason"] != string(want.Reason) {
		t.Fatalf("metadata reason = %q, want %q", info.Metadata["reason"], want.Reason)
	}
	if got := database.BackendIsolationConflictFromMetadata(info.Metadata); !reflect.DeepEqual(got, want) {
		t.Fatalf("metadata rebuilds %#v, want %#v", got, want)
	}
}
