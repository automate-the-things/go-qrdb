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

package quic

import (
	"context"
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// featureWithdrawAdmin is an admin double implementing
// service.FeatureWithdrawer, recording the feature it was asked to withdraw.
type featureWithdrawAdmin struct {
	*mockAdminService
	got  feature.Feature
	resp *service.FeatureWithdrawal
	err  error
}

var _ service.FeatureWithdrawer = (*featureWithdrawAdmin)(nil)

func (a *featureWithdrawAdmin) WithdrawFeature(_ context.Context, f feature.Feature) (*service.FeatureWithdrawal, error) {
	a.got = f
	return a.resp, a.err
}

func withdrawPayload(t *testing.T, f string) []byte {
	t.Helper()
	payload, err := proto.Marshal(&pb.WithdrawFeatureRequest{Feature: f})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return payload
}

func TestHandleWithdrawFeature_Success(t *testing.T) {
	admin := &featureWithdrawAdmin{mockAdminService: &mockAdminService{}, resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "upgrade-probe", Decision: "withdrawn", WithdrawnBy: []uint64{1},
	}}
	srv := newTestServer(&mockKVService{}, admin)

	out, err := srv.handleWithdrawFeature(context.Background(), withdrawPayload(t, "upgrade-probe"))
	if err != nil {
		t.Fatalf("handleWithdrawFeature: %v", err)
	}
	if admin.got != "upgrade-probe" {
		t.Fatalf("service asked to withdraw %q, want upgrade-probe", admin.got)
	}
	var resp pb.WithdrawFeatureResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.GetNodeId() != "node-a" || resp.GetFeature() != "upgrade-probe" || resp.GetDecision() != "withdrawn" ||
		!slices.Equal(resp.GetWithdrawnBy(), []uint64{1}) {
		t.Fatalf("response = %v", &resp)
	}
}

func TestHandleWithdrawFeature_TypedRefusals(t *testing.T) {
	activated := &featureWithdrawAdmin{mockAdminService: &mockAdminService{}, err: &featuregate.WithdrawActivatedError{Feature: "guarded-writes"}}
	_, err := newTestServer(&mockKVService{}, activated).handleWithdrawFeature(context.Background(), withdrawPayload(t, "guarded-writes"))
	var activatedErr *featuregate.WithdrawActivatedError
	if !errors.As(err, &activatedErr) || activatedErr.Feature != "guarded-writes" {
		t.Fatalf("committed activation: err = %v, want *featuregate.WithdrawActivatedError", err)
	}

	unknown := &featureWithdrawAdmin{mockAdminService: &mockAdminService{}, err: &featuregate.UnknownFeatureError{Feature: "nope"}}
	_, err = newTestServer(&mockKVService{}, unknown).handleWithdrawFeature(context.Background(), withdrawPayload(t, "nope"))
	var unknownErr *featuregate.UnknownFeatureError
	if !errors.As(err, &unknownErr) || unknownErr.Feature != "nope" {
		t.Fatalf("feature not gated: err = %v, want *featuregate.UnknownFeatureError", err)
	}
}

func TestHandleWithdrawFeature_UnsupportedAndUnmarshal(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	_, err := srv.handleWithdrawFeature(context.Background(), nil)
	var unsupported *service.FeatureWithdrawUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("admin without the capability: err = %v", err)
	}

	_, err = srv.handleWithdrawFeature(context.Background(), []byte{0xff, 0xfe})
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("bad payload: err = %v, want *UnmarshalError", err)
	}
}

// TestHandleWithdrawFeature_RequiresItsPermission pins admin.WithdrawFeature
// to admin:feature_withdraw: a caller holding the other admin permissions is
// refused, and the permission alone opens it.
func TestHandleWithdrawFeature_RequiresItsPermission(t *testing.T) {
	const method = "admin.WithdrawFeature"
	denied := authorizeServer(authtest.NewGrantAuthorizer(map[string][]string{
		"alice": {string(permission.AdminStateHash), string(permission.AdminStatus)},
	}))
	var authzErr *AuthorizationError
	if err := denied.authorize(authorizeCaller("alice"), method); !errors.As(err, &authzErr) {
		t.Fatalf("without admin:feature_withdraw: err = %v, want *AuthorizationError", err)
	}

	allowed := authorizeServer(authtest.NewGrantAuthorizer(map[string][]string{
		"alice": {string(permission.AdminFeatureWithdraw)},
	}))
	if err := allowed.authorize(authorizeCaller("alice"), method); err != nil {
		t.Fatalf("with admin:feature_withdraw: err = %v, want authorized", err)
	}
}
