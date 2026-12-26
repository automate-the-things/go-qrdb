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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A user update that lost a race is an ABORTED frame carrying the
// USER_CONCURRENT_UPDATE refusal, so a client rebuilds the retryable conflict
// (go-qrdb#938).
func TestErrorPayloadOf_UserConcurrentUpdateCarriesTheRefusal(t *testing.T) {
	err := &user.ConcurrentUpdateError{ID: 7}
	if got := ServiceErrorStatus(err); got != wire.StatusAborted {
		t.Fatalf("ServiceErrorStatus = %s, want StatusAborted", wire.StatusName(got))
	}
	info := errorPayloadOf(err).Info
	if info == nil || info.Domain != replicaforward.ErrorDomain || info.Reason != transport.ReasonUserConcurrentUpdate {
		t.Fatalf("error frame info = %+v, want the %s refusal", info, transport.ReasonUserConcurrentUpdate)
	}
	if got := transport.UserConcurrentUpdateFromMetadata(info.Metadata); got.ID != 7 {
		t.Fatalf("metadata decodes to %+v, want the lost race of user 7", got)
	}
}

// A failed rollback over a lost race carries no refusal: it is DataLoss, not a
// conflict for the client to re-read and retry.
func TestErrorPayloadOf_CompensationOverConcurrentUpdateCarriesNoRefusal(t *testing.T) {
	err := &user.IndexCompensationError{
		Op: "update", UserID: 7,
		Cause:    &user.ConcurrentUpdateError{ID: 7},
		Failures: []error{errors.New("restore failed")},
	}
	if info := errorPayloadOf(err).Info; info != nil {
		t.Fatalf("error frame info = %+v, want none", info)
	}
}
