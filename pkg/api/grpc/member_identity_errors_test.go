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
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// memberIdentityCauses is one cause per refusal kind.
var memberIdentityCauses = map[service.MemberIdentityRefusal]error{
	service.IdentityInvalid:               &cluster.MemberIdentityFormatError{Identity: "x"},
	service.IdentityConflict:              &cluster.MemberIdentityConflictError{ReplicaID: 2},
	service.IdentityUnknown:               &cluster.MemberIdentityUnknownError{ReplicaID: 4},
	service.IdentityMembershipUnavailable: &cluster.MembershipReadError{ShardID: 1, Err: errors.New("no leader")},
}

// TestMapServiceError_MemberIdentity pins every member-identity refusal to
// its gRPC code (MCP renders the same codes through ServiceErrorCode).
func TestMapServiceError_MemberIdentity(t *testing.T) {
	want := map[service.MemberIdentityRefusal]codes.Code{
		service.IdentityInvalid:               codes.InvalidArgument,
		service.IdentityConflict:              codes.FailedPrecondition,
		service.IdentityUnknown:               codes.FailedPrecondition,
		service.IdentityMembershipUnavailable: codes.Unavailable,
	}
	for refusal, cause := range memberIdentityCauses {
		err := &service.MemberIdentityError{ReplicaID: 4, Err: cause}
		if err.Refusal() != refusal {
			t.Fatalf("%T classified as %d, want %d", cause, err.Refusal(), refusal)
		}
		if got := status.Code(mapServiceError(err)); got != want[refusal] {
			t.Errorf("%T: code %s, want %s", cause, got, want[refusal])
		}
		if got := ServiceErrorCode(err); got != want[refusal] {
			t.Errorf("ServiceErrorCode(%T) = %s, want %s", cause, got, want[refusal])
		}
	}
}
