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

package unix

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestPublicHealth_RateLimited_Unix drives public Health through the Unix
// server's own admission chain with a limiter whose admin:health quota is
// one: the first unauthenticated call is served, the second is refused
// ResourceExhausted before the handler runs.
func TestPublicHealth_RateLimited_Unix(t *testing.T) {
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(dispatchDenyAuthorizer{},
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithRateLimiter(limiter),
		authmw.WithRateLimitPolicies(authtest.OneToken(publicverbs.Table[publicverbs.VerbHealth].RateLimit)))
	if err := mw.RegisterPublicGRPCMethods(publicverbs.GRPCFullMethods(pb.QRDBService_ServiceDesc.ServiceName)); err != nil {
		t.Fatalf("RegisterPublicGRPCMethods: %v", err)
	}
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-public-ratelimit.sock", WithAuthMiddleware(mw))
	unary, _ := srv.admissionChains()

	info := &grpc.UnaryServerInfo{FullMethod: "/" + pb.QRDBService_ServiceDesc.ServiceName + "/" + publicverbs.Table[publicverbs.VerbHealth].GRPC}
	served := 0
	handler := func(context.Context, any) (any, error) { served++; return &pb.HealthResponse{}, nil }

	if _, err := unary(context.Background(), nil, info, handler); err != nil {
		t.Fatalf("first Health: %v", err)
	}
	_, err := unary(context.Background(), nil, info, handler)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second Health: err = %v, want ResourceExhausted", err)
	}
	if served != 1 {
		t.Fatalf("handler served %d calls, want 1", served)
	}
}
