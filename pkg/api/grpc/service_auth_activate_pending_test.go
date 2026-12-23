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

// activatingUserService is the package's mockUserService plus the two
// activation capabilities (user.PendingActivator, user.CertActivator), so a
// test drives ActivatePending and ActivateWithCertBinding through the real
// server methods. The plain mockUserService implements neither, which is the
// store-cannot-activate case.
type activatingUserService struct {
	*mockUserService
	activatePendingFn  func(ctx context.Context, userID uint64) (*user.User, error)
	activateWithCertFn func(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*user.User, error)
}

func (m *activatingUserService) ActivatePending(ctx context.Context, userID uint64) (*user.User, error) {
	return m.activatePendingFn(ctx, userID)
}

func (m *activatingUserService) ActivateWithCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*user.User, error) {
	return m.activateWithCertFn(ctx, userID, thumbprint, notAfterUnix)
}

func activatePendingSvc(fn func(ctx context.Context, userID uint64) (*user.User, error)) *activatingUserService {
	return &activatingUserService{mockUserService: &mockUserService{}, activatePendingFn: fn}
}

func activateWithCertSvc(fn func(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*user.User, error)) *activatingUserService {
	return &activatingUserService{mockUserService: &mockUserService{}, activateWithCertFn: fn}
}

func TestActivatePending_SuccessReturnsTheActivatedUser(t *testing.T) {
	var gotID uint64
	svc := activatePendingSvc(func(_ context.Context, userID uint64) (*user.User, error) {
		gotID = userID
		return &user.User{ID: userID, Username: "alice"}, nil
	})
	s := &qrdbServiceServer{userSvc: svc}

	resp, err := s.ActivatePending(context.Background(), &pb.ActivatePendingRequest{UserId: 1001})
	if err != nil {
		t.Fatalf("ActivatePending: %v", err)
	}
	if gotID != 1001 {
		t.Fatalf("store got user id %d, want 1001", gotID)
	}
	if resp.GetId() != 1001 || resp.GetUsername() != "alice" {
		t.Fatalf("response = %+v, want id 1001 alice", resp)
	}
}

func TestActivatePending_OverTheWire(t *testing.T) {
	svc := activatePendingSvc(func(_ context.Context, userID uint64) (*user.User, error) {
		return &user.User{ID: userID, Username: "alice"}, nil
	})
	client, cleanup := startTestServerFull(t, WithUserService(svc))
	defer cleanup()

	resp, err := client.ActivatePending(context.Background(), &pb.ActivatePendingRequest{UserId: 7})
	if err != nil {
		t.Fatalf("ActivatePending: %v", err)
	}
	if resp.GetId() != 7 {
		t.Fatalf("response user id = %d, want 7", resp.GetId())
	}
}

func TestActivatePending_ErrorCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"not pending", &user.AccountNotPendingError{ID: 1001, Lifecycle: "active"}, codes.FailedPrecondition},
		{"concurrent update", &user.ConcurrentUpdateError{ID: 1001}, codes.Aborted},
		{"not found", &user.UserNotFoundError{ID: 1001}, codes.NotFound},
		{"store error", &user.StoreError{Op: "activate_pending", Detail: "commit", Err: errors.New("disk")}, codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := activatePendingSvc(func(context.Context, uint64) (*user.User, error) { return nil, tt.err })
			s := &qrdbServiceServer{userSvc: svc}

			_, err := s.ActivatePending(context.Background(), &pb.ActivatePendingRequest{UserId: 1001})
			if st, _ := status.FromError(err); st.Code() != tt.want {
				t.Fatalf("code = %s (%v), want %s", st.Code(), err, tt.want)
			}
		})
	}
}

func TestActivatePending_StoreWithoutActivationIsRefused(t *testing.T) {
	s := &qrdbServiceServer{userSvc: &mockUserService{}}

	_, err := s.ActivatePending(context.Background(), &pb.ActivatePendingRequest{UserId: 1001})
	if err == nil {
		t.Fatal("expected an error from a store that cannot activate")
	}
	if st, _ := status.FromError(err); st.Code() == codes.OK {
		t.Fatalf("code = OK, want a refusal")
	}
}

func TestActivatePending_NilServiceIsUnimplemented(t *testing.T) {
	s := &qrdbServiceServer{}

	_, err := s.ActivatePending(context.Background(), &pb.ActivatePendingRequest{UserId: 1001})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("code = %s, want Unimplemented", st.Code())
	}
}

func TestActivateWithCertBinding_SuccessCarriesTheBinding(t *testing.T) {
	var gotID uint64
	var gotTP string
	var gotNotAfter int64
	svc := activateWithCertSvc(func(_ context.Context, userID uint64, tp string, notAfter int64) (*user.User, error) {
		gotID, gotTP, gotNotAfter = userID, tp, notAfter
		return &user.User{ID: userID, Username: "alice"}, nil
	})
	s := &qrdbServiceServer{userSvc: svc}

	resp, err := s.ActivateWithCertBinding(context.Background(), &pb.ActivateWithCertBindingRequest{
		UserId: 1001, Thumbprint: "AAAA", NotAfterUnix: 4102444800,
	})
	if err != nil {
		t.Fatalf("ActivateWithCertBinding: %v", err)
	}
	if gotID != 1001 || gotTP != "AAAA" || gotNotAfter != 4102444800 {
		t.Fatalf("store got (%d, %q, %d), want (1001, AAAA, 4102444800)", gotID, gotTP, gotNotAfter)
	}
	if resp.GetId() != 1001 {
		t.Fatalf("response user id = %d, want 1001", resp.GetId())
	}
}

func TestActivateWithCertBinding_ErrorCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"not pending", &user.AccountNotPendingError{ID: 1001, Lifecycle: "disabled"}, codes.FailedPrecondition},
		{"concurrent update", &user.ConcurrentUpdateError{ID: 1001}, codes.Aborted},
		{"hijack", &user.CertBindingConflictError{Thumbprint: "AAAA", BoundUserID: 7, TargetUserID: 1001}, codes.AlreadyExists},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := activateWithCertSvc(func(context.Context, uint64, string, int64) (*user.User, error) { return nil, tt.err })
			s := &qrdbServiceServer{userSvc: svc}

			_, err := s.ActivateWithCertBinding(context.Background(), &pb.ActivateWithCertBindingRequest{UserId: 1001, Thumbprint: "AAAA"})
			if st, _ := status.FromError(err); st.Code() != tt.want {
				t.Fatalf("code = %s (%v), want %s", st.Code(), err, tt.want)
			}
		})
	}
}

func TestActivateWithCertBinding_NilServiceIsUnimplemented(t *testing.T) {
	s := &qrdbServiceServer{}

	_, err := s.ActivateWithCertBinding(context.Background(), &pb.ActivateWithCertBindingRequest{UserId: 1001})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("code = %s, want Unimplemented", st.Code())
	}
}
