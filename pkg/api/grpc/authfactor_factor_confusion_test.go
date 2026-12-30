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
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/authfactorstest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestAuthFactorVerify_CallerFactorNameCannotOverrideEnrollment is go-qrdb#577
// on the gRPC transport (and so on Unix, which registers the same
// AuthFactorService): a challenge for a strict-factor enrollment, verified
// under the name of a permissive factor, is refused as InvalidArgument and the
// permissive factor is never consulted. The real service backs the server.
func TestAuthFactorVerify_CallerFactorNameCannotOverrideEnrollment(t *testing.T) {
	ctx := context.Background()
	strict := authfactorstest.New("piv")
	weak := authfactorstest.NewPermissive("presence")
	svc, err := service.NewAuthFactorService(service.AuthFactorServiceConfig{
		Factors: []authfactors.Factor{strict, weak},
		KV:      kvstore.NewMemoryKVStore(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	srv := &authFactorServer{svc: svc}

	enr, err := srv.EnrollFactor(ctx, &pb.EnrollFactorRequest{FactorName: "piv", Subject: "custodian"})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	challenge := func() *pb.ChallengeFactorResponse {
		c, err := srv.ChallengeFactor(ctx, &pb.ChallengeFactorRequest{EnrollmentId: enr.GetEnrollmentId()})
		if err != nil {
			t.Fatalf("ChallengeFactor: %v", err)
		}
		return c
	}

	c := challenge()
	_, err = srv.VerifyFactor(ctx, &pb.VerifyFactorRequest{
		FactorName: "presence", ChallengeId: c.GetChallengeId(), Value: []byte("anything"),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("verify through the permissive factor: code %s (%v), want InvalidArgument", status.Code(err), err)
	}
	if weak.Verifies() != 0 {
		t.Fatalf("the caller-named factor's Verify ran %d times", weak.Verifies())
	}

	c = challenge()
	if _, err := srv.VerifyFactor(ctx, &pb.VerifyFactorRequest{
		FactorName: "piv", ChallengeId: c.GetChallengeId(), Value: strict.Respond(c.GetNonce()),
	}); err != nil {
		t.Fatalf("verify through the enrolled factor: %v", err)
	}
}
