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
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// emailLookupUserService resolves GetUserByEmail to a fixed user, so the
// success path reaches the response builder.
type emailLookupUserService struct {
	*mockUserService
	gotTenant, gotEmail string
}

func (m *emailLookupUserService) GetUserByEmail(_ context.Context, tenantID, email string) (*user.User, error) {
	m.gotTenant, m.gotEmail = tenantID, email
	return &user.User{ID: 42, Username: "alice", Email: email}, nil
}

func TestGetUserByEmail_ReturnsUser(t *testing.T) {
	svc := &emailLookupUserService{mockUserService: &mockUserService{}}
	s := &qrdbServiceServer{userSvc: svc}

	resp, err := s.GetUserByEmail(context.Background(), &pb.GetUserByEmailRequest{TenantId: "t1", Email: "alice@example.com"})
	if err != nil {
		t.Fatalf("GetUserByEmail: %v", err)
	}
	if svc.gotTenant != "t1" || svc.gotEmail != "alice@example.com" {
		t.Fatalf("store got (%q, %q), want (t1, alice@example.com)", svc.gotTenant, svc.gotEmail)
	}
	if resp.Id != 42 || resp.Username != "alice" {
		t.Fatalf("response = %+v, want id 42 alice", resp)
	}
}

func TestGetUserByEmail_NotFound(t *testing.T) {
	s := &qrdbServiceServer{userSvc: &mockUserService{getByEmailErr: &user.UserNotFoundError{ID: 0}}}

	_, err := s.GetUserByEmail(context.Background(), &pb.GetUserByEmailRequest{TenantId: "t1", Email: "nobody@example.com"})
	if st, _ := status.FromError(err); st.Code() != codes.NotFound {
		t.Fatalf("code = %s (%v), want NotFound", st.Code(), err)
	}
}

func TestGetUserByEmail_NilServiceIsUnimplemented(t *testing.T) {
	s := &qrdbServiceServer{}

	_, err := s.GetUserByEmail(context.Background(), &pb.GetUserByEmailRequest{Email: "alice@example.com"})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("code = %s, want Unimplemented", st.Code())
	}
}
