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

package errclass

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestRefusal_BackendIsolationConflictCarriesReason: the OD-7 refusal, bare
// and wrapped, leaves errclass with its structured reason and metadata that
// carry the typed reason field and rebuild the error.
func TestRefusal_BackendIsolationConflictCarriesReason(t *testing.T) {
	want := &database.BackendIsolationConflictError{
		Name: "blobs", Backend: database.BackendObjstore, Isolation: "volume",
		Reason: database.BackendIsolationKeyNamesVisibleDataOutsideRoot,
	}
	for _, err := range []error{want, fmt.Errorf("create: %w", want)} {
		reason, md, ok := Refusal(err)
		if !ok || reason != database.ReasonBackendIsolationConflict {
			t.Fatalf("Refusal(%v) = %q, %v; want %q", err, reason, ok, database.ReasonBackendIsolationConflict)
		}
		if md["reason"] != string(database.BackendIsolationKeyNamesVisibleDataOutsideRoot) {
			t.Fatalf("metadata reason = %q, want %q", md["reason"], database.BackendIsolationKeyNamesVisibleDataOutsideRoot)
		}
		if got := database.BackendIsolationConflictFromMetadata(md); !reflect.DeepEqual(got, want) {
			t.Fatalf("metadata rebuilds %#v, want %#v", got, want)
		}
		if got := Classify(err); got != Unprocessable {
			t.Fatalf("Classify = %v, want Unprocessable", got)
		}
	}
}
