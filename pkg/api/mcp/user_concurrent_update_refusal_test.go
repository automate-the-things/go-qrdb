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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A user update that lost a race is an ABORTED tool error carrying the
// USER_CONCURRENT_UPDATE refusal, so a client rebuilds the retryable conflict
// (go-qrdb#938).
func TestClassifiedToolError_UserConcurrentUpdateCarriesTheRefusal(t *testing.T) {
	err := &user.ConcurrentUpdateError{ID: 7}
	payload, ok := wire.DecodeErrorPayload(classifiedToolError("qrdb_user_update", err).StructuredContent)
	if !ok || payload.Code != wire.CodeAborted || payload.Reason != transport.ReasonUserConcurrentUpdate {
		t.Fatalf("payload = %+v (ok %v), want CodeAborted with the %s refusal", payload, ok, transport.ReasonUserConcurrentUpdate)
	}
	if got := transport.UserConcurrentUpdateFromMetadata(payload.Metadata); got.ID != 7 {
		t.Fatalf("metadata decodes to %+v, want the lost race of user 7", got)
	}
}

// A failed rollback over a lost race carries no refusal: it is DataLoss, not a
// conflict for the client to re-read and retry.
func TestClassifiedToolError_CompensationOverConcurrentUpdateCarriesNoRefusal(t *testing.T) {
	err := &user.IndexCompensationError{
		Op: "update", UserID: 7,
		Cause:    &user.ConcurrentUpdateError{ID: 7},
		Failures: []error{errors.New("restore failed")},
	}
	payload, ok := wire.DecodeErrorPayload(classifiedToolError("qrdb_user_update", err).StructuredContent)
	if !ok || payload.Code == wire.CodeAborted || payload.Reason != "" || payload.Metadata != nil {
		t.Fatalf("payload = %+v (ok %v), want a non-retryable error with no refusal", payload, ok)
	}
}
