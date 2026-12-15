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

package unix

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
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

func TestWithdrawFeature_Converts(t *testing.T) {
	admin := &featureWithdrawAdmin{mockAdminService: newMockAdminService(), resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "example-feature", Decision: "withdrawn", WithdrawnBy: []uint64{1, 2},
	}}
	tr, cleanup := connectTransport(t, newMockKVService(), admin)
	defer cleanup()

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

// Each withdrawal refusal reaches the caller as a RequestError whose reason
// and metadata rebuild the typed featuregate error.
func TestWithdrawFeature_CarriesTheRefusals(t *testing.T) {
	cases := []struct {
		err     error
		reason  string
		rebuild func(map[string]string) error
	}{
		{&featuregate.WithdrawActivatedError{Feature: "example-feature"}, featuregate.ReasonWithdrawActivated,
			func(md map[string]string) error { return featuregate.WithdrawActivatedFromMetadata(md) }},
		{&featuregate.UnknownFeatureError{Feature: "example-feature"}, featuregate.ReasonUnknownFeature,
			func(md map[string]string) error { return featuregate.UnknownFeatureFromMetadata(md) }},
	}
	for _, c := range cases {
		tr, cleanup := connectTransport(t, newMockKVService(), &featureWithdrawAdmin{mockAdminService: newMockAdminService(), err: c.err})
		_, err := tr.WithdrawFeature(context.Background(), "example-feature")
		cleanup()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Reason != c.reason {
			t.Fatalf("WithdrawFeature refused with %T = %v; want a RequestError of reason %s", c.err, err, c.reason)
		}
		if got := c.rebuild(reqErr.Metadata); got.Error() != c.err.Error() {
			t.Fatalf("metadata rebuilds %v, want %v", got, c.err)
		}
	}
}

func TestWithdrawFeature_Failures(t *testing.T) {
	ctx := context.Background()
	plain, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()
	var unsupported *transport.CapabilityUnsupportedError
	if _, err := plain.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &unsupported) {
		t.Fatalf("admin without the capability = %v, want *transport.CapabilityUnsupportedError", err)
	}

	ungated, cleanup2 := connectTransport(t, newMockKVService(), &featureWithdrawAdmin{mockAdminService: newMockAdminService(), err: &service.FeatureWithdrawUnsupportedError{}})
	defer cleanup2()
	if _, err := ungated.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &unsupported) {
		t.Fatalf("a node with no feature gate = %v, want *transport.CapabilityUnsupportedError", err)
	}

	_ = ungated.Close()
	var closed *transport.ClosedError
	if _, err := ungated.WithdrawFeature(ctx, "example-feature"); !errors.As(err, &closed) {
		t.Fatalf("WithdrawFeature on a closed transport = %v, want *transport.ClosedError", err)
	}
}
