// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpc

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// featureWithdrawAdmin is an admin double implementing
// service.FeatureWithdrawer, recording the feature it was asked to withdraw.
type featureWithdrawAdmin struct {
	*mockAdminService
	called bool
	got    feature.Feature
	resp   *service.FeatureWithdrawal
	err    error
}

func (a *featureWithdrawAdmin) WithdrawFeature(_ context.Context, f feature.Feature) (*service.FeatureWithdrawal, error) {
	a.called = true
	a.got = f
	return a.resp, a.err
}

func TestGRPC_WithdrawFeature_ConvertsTheResponse(t *testing.T) {
	admin := &featureWithdrawAdmin{mockAdminService: newMockAdminService(), resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "upgrade-probe", Decision: "withdrawn", WithdrawnBy: []uint64{1, 3},
	}}
	s := &qrdbServiceServer{adminSvc: admin}

	resp, err := s.WithdrawFeature(context.Background(), &pb.WithdrawFeatureRequest{Feature: "upgrade-probe"})
	if err != nil {
		t.Fatalf("WithdrawFeature: %v", err)
	}
	if admin.got != "upgrade-probe" {
		t.Fatalf("service asked to withdraw %q, want upgrade-probe", admin.got)
	}
	if resp.GetNodeId() != "node-a" || resp.GetFeature() != "upgrade-probe" || resp.GetDecision() != "withdrawn" ||
		!slices.Equal(resp.GetWithdrawnBy(), []uint64{1, 3}) {
		t.Fatalf("response = %v", resp)
	}
}

func TestGRPC_WithdrawFeature_TypedRefusals(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		code   codes.Code
		reason string
	}{
		{"committed activation", &featuregate.WithdrawActivatedError{Feature: "guarded-writes"}, codes.FailedPrecondition, featuregate.ReasonWithdrawActivated},
		{"feature not gated", &featuregate.UnknownFeatureError{Feature: "nope"}, codes.InvalidArgument, featuregate.ReasonUnknownFeature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &qrdbServiceServer{adminSvc: &featureWithdrawAdmin{mockAdminService: newMockAdminService(), err: tc.err}}
			_, err := s.WithdrawFeature(context.Background(), &pb.WithdrawFeatureRequest{Feature: "x"})
			st, _ := status.FromError(err)
			if st.Code() != tc.code {
				t.Fatalf("err = %v, want %s", err, tc.code)
			}
			if !statusCarriesReason(st, tc.reason) {
				t.Fatalf("status details = %v, want the reason %s", st.Details(), tc.reason)
			}
		})
	}
}

// statusCarriesReason reports whether st carries an ErrorInfo whose reason
// is reason.
func statusCarriesReason(st *status.Status, reason string) bool {
	for _, d := range st.Details() {
		if info, ok := d.(interface{ GetReason() string }); ok && info.GetReason() == reason {
			return true
		}
	}
	return false
}

func TestGRPC_WithdrawFeature_UnsupportedAndUnconfigured(t *testing.T) {
	s := &qrdbServiceServer{adminSvc: newMockAdminService()}
	_, err := s.WithdrawFeature(context.Background(), &pb.WithdrawFeatureRequest{Feature: "x"})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("admin without the capability: err = %v, want Unimplemented", err)
	}

	s = &qrdbServiceServer{}
	if _, err := s.WithdrawFeature(context.Background(), &pb.WithdrawFeatureRequest{Feature: "x"}); err == nil {
		t.Fatal("no admin service: want an error")
	}
}

// TestGRPC_WithdrawFeature_RequiresItsPermission runs the RPC through the
// auth interceptor: a caller holding the other admin permissions is refused
// before the handler is reached, and admin:feature_withdraw opens it.
func TestGRPC_WithdrawFeature_RequiresItsPermission(t *testing.T) {
	if got, ok := middleware.LookupGRPCFromDescriptor(pb.QRDBService_WithdrawFeature_FullMethodName); !ok || got != permission.AdminFeatureWithdraw {
		t.Fatalf("descriptor permission = (%q, %v), want (%q, true)", got, ok, permission.AdminFeatureWithdraw)
	}

	call := func(granted ...string) (*featureWithdrawAdmin, error) {
		admin := &featureWithdrawAdmin{mockAdminService: newMockAdminService(), resp: &service.FeatureWithdrawal{Decision: "withdrawn"}}
		s := &qrdbServiceServer{adminSvc: admin}
		mw := middleware.New(
			authtest.NewGrantAuthorizer(map[string][]string{"alice": granted}),
			middleware.WithRoleResolver(authtest.BuiltInRoles(t)),
			middleware.WithAuthenticator(authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: "t1"})),
		)
		info := &grpc.UnaryServerInfo{FullMethod: pb.QRDBService_WithdrawFeature_FullMethodName}
		_, err := mw.UnaryInterceptor()(context.Background(), &pb.WithdrawFeatureRequest{Feature: "upgrade-probe"}, info,
			func(ctx context.Context, req any) (any, error) {
				return s.WithdrawFeature(ctx, req.(*pb.WithdrawFeatureRequest))
			})
		return admin, err
	}

	admin, err := call(string(permission.AdminStateHash), string(permission.AdminStatus))
	if code := status.Code(err); code != codes.PermissionDenied {
		t.Fatalf("without admin:feature_withdraw: code = %s (%v), want PermissionDenied", code, err)
	}
	if admin.called {
		t.Fatal("a caller without admin:feature_withdraw reached the service")
	}

	admin, err = call(string(permission.AdminFeatureWithdraw))
	if err != nil || !admin.called {
		t.Fatalf("with admin:feature_withdraw: err = %v called = %v, want the service reached", err, admin.called)
	}
}
