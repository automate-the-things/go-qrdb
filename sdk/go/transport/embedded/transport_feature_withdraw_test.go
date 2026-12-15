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

package embedded

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// featureWithdrawAdmin is an admin double implementing
// service.FeatureWithdrawer, recording the feature it was asked to withdraw.
type featureWithdrawAdmin struct {
	mockAdminService
	got  feature.Feature
	resp *service.FeatureWithdrawal
	err  error
}

var _ service.FeatureWithdrawer = (*featureWithdrawAdmin)(nil)

func (a *featureWithdrawAdmin) WithdrawFeature(_ context.Context, f feature.Feature) (*service.FeatureWithdrawal, error) {
	a.got = f
	return a.resp, a.err
}

func TestEmbedded_WithdrawFeature_Converts(t *testing.T) {
	admin := &featureWithdrawAdmin{resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "example-feature", Decision: "withdrawn", WithdrawnBy: []uint64{1, 2},
	}}
	tr, err := New(newMockKVService(), admin)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, err := tr.WithdrawFeature(context.Background(), "example-feature")
	if err != nil {
		t.Fatalf("WithdrawFeature: %v", err)
	}
	if admin.got != "example-feature" {
		t.Fatalf("service asked to withdraw %q, want example-feature", admin.got)
	}
	if got.NodeID != "node-a" || got.Feature != "example-feature" || got.Decision != "withdrawn" || !slices.Equal(got.WithdrawnBy, []uint64{1, 2}) {
		t.Fatalf("WithdrawFeature = %+v, want node-a example-feature withdrawn [1 2]", got)
	}
}

// An in-process caller sees each withdrawal refusal typed, as the network
// transports' callers do once ClusterClient rebuilds it.
func TestEmbedded_WithdrawFeature_KeepsTheRefusalTypes(t *testing.T) {
	ctx := context.Background()
	activated, err := New(newMockKVService(), &featureWithdrawAdmin{err: &featuregate.WithdrawActivatedError{Feature: "example-feature"}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := activated.WithdrawFeature(ctx, "example-feature"); !errors.As(err, new(*featuregate.WithdrawActivatedError)) {
		t.Fatalf("WithdrawFeature of an activated feature = %v; want *featuregate.WithdrawActivatedError", err)
	}
	unknown, err := New(newMockKVService(), &featureWithdrawAdmin{err: &featuregate.UnknownFeatureError{Feature: "example-feature"}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := unknown.WithdrawFeature(ctx, "example-feature"); !errors.As(err, new(*featuregate.UnknownFeatureError)) {
		t.Fatalf("WithdrawFeature of an ungated feature = %v; want *featuregate.UnknownFeatureError", err)
	}
}

// An in-process caller scoped to a tenant is refused by the real admin
// service, as a remote tenant caller is refused by the RBAC entry check.
func TestEmbedded_WithdrawFeature_RefusesATenantContext(t *testing.T) {
	tr, err := New(newMockKVService(), service.NewAdminService(nil))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var denied *tenant.CrossTenantDeniedError
	if _, err := tr.WithdrawFeature(tenant.WithTenantID(context.Background(), "acme"), "example-feature"); !errors.As(err, &denied) {
		t.Fatalf("WithdrawFeature as acme = %v; want *tenant.CrossTenantDeniedError", err)
	}
}

func TestEmbedded_WithdrawFeature_Failures(t *testing.T) {
	ctx := context.Background()
	plain, err := New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var unsupported *transport.CapabilityUnsupportedError
	if _, err := plain.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &unsupported) {
		t.Fatalf("admin without the capability = %v, want *transport.CapabilityUnsupportedError", err)
	}

	tr, err := New(newMockKVService(), &featureWithdrawAdmin{err: &service.FeatureWithdrawUnsupportedError{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := tr.WithdrawFeature(ctx, "example-feature"); err == nil {
		t.Fatal("WithdrawFeature on a node with no feature gate succeeded")
	}
	_ = tr.Close()
	var closed *transport.ClosedError
	if _, err := tr.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &closed) {
		t.Fatalf("WithdrawFeature on a closed transport = %v, want *transport.ClosedError", err)
	}
}
