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
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestUserProjection_FactorLookupFailureIsUnavailable asserts a factor-store
// failure while projecting a user fails the RPC with Unavailable instead of
// reporting the account as having no second factor.
func TestUserProjection_FactorLookupFailureIsUnavailable(t *testing.T) {
	u := &user.User{ID: 1, Username: "alice"}
	svc := &mockUserService{getResult: u, listResult: &user.ListUsersResponse{Users: []*user.User{u}}}
	s := &qrdbServiceServer{userSvc: svc, userAuthFactorSvc: &mockUserAuthFactorSvc{listErr: errors.New("factor store down")}}

	tests := []struct {
		name string
		call func() error
	}{
		{name: "get", call: func() error {
			_, err := s.GetUser(context.Background(), &pb.GetUserRequest{Id: 1})
			return err
		}},
		{name: "list", call: func() error {
			_, err := s.ListUsers(context.Background(), &pb.ListUsersRequest{})
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := status.Code(tt.call()); got != codes.Unavailable {
				t.Fatalf("code = %v, want Unavailable", got)
			}
		})
	}
}
