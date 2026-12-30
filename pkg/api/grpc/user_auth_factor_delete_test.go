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
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func TestUserAuthFactor_Delete_Success(t *testing.T) {
	svc := newFullMockUserAuthFactorSvc()
	conn, cleanup := startServerWithUserAuthFactorFull(t, svc)
	defer cleanup()

	resp, err := pb.NewUserAuthFactorServiceClient(conn).Delete(context.Background(), &pb.UserAuthFactorDeleteRequest{
		FactorId: "factor-1",
		Force:    true,
	})
	if err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if resp.GetStatus() != "deleted" {
		t.Fatalf("status = %q, want deleted", resp.GetStatus())
	}
	if svc.deletedID != "factor-1" || !svc.deletedForce {
		t.Fatalf("service saw (%q, %v), want (factor-1, true)", svc.deletedID, svc.deletedForce)
	}
}

func TestUserAuthFactor_Delete_Error(t *testing.T) {
	cases := map[string]struct {
		err  error
		want codes.Code
	}{
		"not found": {err: &auth.FactorNotFoundError{FactorID: "x"}, want: codes.NotFound},
		"revoked":   {err: &auth.FactorRevokedError{FactorID: "x"}, want: codes.FailedPrecondition},
		"last":      {err: &auth.LastFactorError{UserID: 1, FactorID: "x"}, want: codes.FailedPrecondition},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc := newFullMockUserAuthFactorSvc()
			svc.deleteErr = tc.err
			conn, cleanup := startServerWithUserAuthFactorFull(t, svc)
			defer cleanup()

			_, err := pb.NewUserAuthFactorServiceClient(conn).Delete(context.Background(), &pb.UserAuthFactorDeleteRequest{
				FactorId: "x",
			})
			if st, _ := status.FromError(err); st.Code() != tc.want {
				t.Fatalf("code = %s, want %s (err %v)", st.Code(), tc.want, err)
			}
		})
	}
}
