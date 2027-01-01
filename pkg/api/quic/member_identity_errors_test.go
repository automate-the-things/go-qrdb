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
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestMapServiceError_MemberIdentity pins every member-identity refusal to
// the wire status matching gRPC's code for it.
func TestMapServiceError_MemberIdentity(t *testing.T) {
	cases := []struct {
		cause error
		want  uint16
	}{
		{&cluster.MemberIdentityFormatError{Identity: "x"}, wire.StatusInvalidArgument},
		{&cluster.MemberIdentityConflictError{ReplicaID: 2}, wire.StatusFailedPrecondition},
		{&cluster.MemberIdentityUnknownError{ReplicaID: 4}, wire.StatusFailedPrecondition},
		{&cluster.MembershipReadError{ShardID: 1, Err: errors.New("no leader")}, wire.StatusUnavailable},
	}
	for _, tc := range cases {
		got, _ := mapServiceError(&service.MemberIdentityError{ReplicaID: 4, Err: tc.cause})
		if got != tc.want {
			t.Errorf("%T: status %d, want %d", tc.cause, got, tc.want)
		}
	}
}

// TestHandleAddMember_CarriesIdentity pins that admin.AddMember hands the
// request's member identity to the admin service.
func TestHandleAddMember_CarriesIdentity(t *testing.T) {
	adminSvc := &mockAdminService{}
	srv := newTestServer(&mockKVService{}, adminSvc)

	identity := "spki:" + strings.Repeat("ab", 32)
	payload, err := proto.Marshal(&pb.AddMemberRequest{ShardId: 1, ReplicaId: 4, RaftAddress: "10.0.0.4:5000", MemberIdentity: identity})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := srv.handleAddMember(context.Background(), payload); err != nil {
		t.Fatalf("handleAddMember: %v", err)
	}
	if adminSvc.addIdentity != identity {
		t.Fatalf("admin service received identity %q, want %q", adminSvc.addIdentity, identity)
	}
}
