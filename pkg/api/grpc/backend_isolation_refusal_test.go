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
