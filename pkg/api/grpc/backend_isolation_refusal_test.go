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

package grpc

import (
	"reflect"
	"testing"

	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestMapServiceError_BackendIsolationConflictCarriesReason pins that the
// OD-7 refusal leaves the gRPC server -- and the unix server, which
// registers the same service -- with its reason and the typed reason field
// in its metadata, which rebuilds the error.
func TestMapServiceError_BackendIsolationConflictCarriesReason(t *testing.T) {
	want := &database.BackendIsolationConflictError{
		Name: "blobs", Backend: database.BackendObjstore, Isolation: "volume",
		Reason: database.BackendIsolationKeyNamesVisibleDataOutsideRoot,
	}
	err := mapServiceError(want)
	reason, md, ok := refusalFromStatus(status.Convert(err))
	if !ok || reason != database.ReasonBackendIsolationConflict {
		t.Fatalf("refusal = %q, %v; want %q", reason, ok, database.ReasonBackendIsolationConflict)
	}
	if md["reason"] != string(want.Reason) {
		t.Fatalf("metadata reason = %q, want %q", md["reason"], want.Reason)
	}
	if got := database.BackendIsolationConflictFromMetadata(md); !reflect.DeepEqual(got, want) {
		t.Fatalf("metadata rebuilds %#v, want %#v", got, want)
	}
}
