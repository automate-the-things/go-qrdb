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
