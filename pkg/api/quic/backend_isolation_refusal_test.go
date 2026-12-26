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
