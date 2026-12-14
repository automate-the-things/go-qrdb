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

package sdk_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// fakeFeatureWithdrawTransport is a cluster transport that also implements
// transport.FeatureWithdrawer.
type fakeFeatureWithdrawTransport struct {
	*fakeClusterTransport
	withdraw func(ctx context.Context, feature string) (*transport.FeatureWithdrawal, error)
}

func (f *fakeFeatureWithdrawTransport) WithdrawFeature(ctx context.Context, feature string) (*transport.FeatureWithdrawal, error) {
	return f.withdraw(ctx, feature)
}

var _ transport.FeatureWithdrawer = (*fakeFeatureWithdrawTransport)(nil)

// withdrawCluster is a ClusterClient over tr.
func withdrawCluster(t *testing.T, tr transport.Transport) *sdk.ClusterClient {
	t.Helper()
	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client.Cluster()
}

// withdrawReturning is a ClusterClient whose transport answers every
// WithdrawFeature with err.
func withdrawReturning(t *testing.T, err error) *sdk.ClusterClient {
	t.Helper()
	return withdrawCluster(t, &fakeFeatureWithdrawTransport{
		fakeClusterTransport: &fakeClusterTransport{},
		withdraw: func(context.Context, string) (*transport.FeatureWithdrawal, error) {
			return nil, err
		},
	})
}

func TestClusterClient_WithdrawFeature_Delegates(t *testing.T) {
	var asked string
	want := &transport.FeatureWithdrawal{NodeID: "node-a", Feature: "example-feature", Decision: "withdrawn", WithdrawnBy: []uint64{1}}
	cc := withdrawCluster(t, &fakeFeatureWithdrawTransport{
		fakeClusterTransport: &fakeClusterTransport{},
		withdraw: func(_ context.Context, feature string) (*transport.FeatureWithdrawal, error) {
			asked = feature
			return want, nil
		},
	})
	got, err := cc.WithdrawFeature(context.Background(), "example-feature")
	if err != nil {
		t.Fatalf("WithdrawFeature: %v", err)
	}
	if asked != "example-feature" {
		t.Fatalf("transport asked to withdraw %q, want example-feature", asked)
	}
	if got.NodeID != want.NodeID || got.Decision != want.Decision || !slices.Equal(got.WithdrawnBy, want.WithdrawnBy) {
		t.Fatalf("WithdrawFeature = %+v, want %+v", got, want)
	}
}

// TestClusterClient_WithdrawFeature_RebuildsTheWireRefusals: a wire
// transport's FEATURE_WITHDRAW_ACTIVATED and FEATURE_UNKNOWN refusals reach
// the caller as the typed featuregate errors, naming the feature.
func TestClusterClient_WithdrawFeature_RebuildsTheWireRefusals(t *testing.T) {
	md := map[string]string{"feature": "example-feature"}

	cc := withdrawReturning(t, &transport.RequestError{StatusCode: 412, Reason: featuregate.ReasonWithdrawActivated, Metadata: md})
	var activated *featuregate.WithdrawActivatedError
	if _, err := cc.WithdrawFeature(context.Background(), "example-feature"); !errors.As(err, &activated) {
		t.Fatalf("got %T (%v), want *featuregate.WithdrawActivatedError", err, err)
	}
	if activated.Feature != "example-feature" {
		t.Fatalf("rebuilt feature %q, want example-feature", activated.Feature)
	}

	cc = withdrawReturning(t, &transport.RequestError{StatusCode: 400, Reason: featuregate.ReasonUnknownFeature, Metadata: md})
	var unknown *featuregate.UnknownFeatureError
	if _, err := cc.WithdrawFeature(context.Background(), "example-feature"); !errors.As(err, &unknown) {
		t.Fatalf("got %T (%v), want *featuregate.UnknownFeatureError", err, err)
	}
	if unknown.Feature != "example-feature" {
		t.Fatalf("rebuilt feature %q, want example-feature", unknown.Feature)
	}
}

// TestClusterClient_WithdrawFeature_KeepsOtherErrors: a refusal whose
// metadata names no feature, a RequestError with another reason, and an
// error that is no RequestError all pass through unchanged.
func TestClusterClient_WithdrawFeature_KeepsOtherErrors(t *testing.T) {
	for name, sent := range map[string]error{
		"activated without a feature": &transport.RequestError{Reason: featuregate.ReasonWithdrawActivated},
		"unknown without a feature":   &transport.RequestError{Reason: featuregate.ReasonUnknownFeature, Metadata: map[string]string{}},
		"other reason":                &transport.RequestError{Reason: "NOT_LEADER"},
		"not a RequestError":          &transport.ClosedError{},
	} {
		t.Run(name, func(t *testing.T) {
			cc := withdrawReturning(t, sent)
			_, err := cc.WithdrawFeature(context.Background(), "example-feature")
			if err != sent {
				t.Fatalf("got %T (%v), want the transport's error unchanged", err, err)
			}
		})
	}
}

// A transport without the capability answers *transport.CapabilityUnsupportedError,
// the type a server without the capability is reported as.
func TestClusterClient_WithdrawFeature_Unsupported(t *testing.T) {
	cc := withdrawCluster(t, &fakeClusterTransport{})
	var unsupported *transport.CapabilityUnsupportedError
	if _, err := cc.WithdrawFeature(context.Background(), "example-feature"); !errors.As(err, &unsupported) {
		t.Fatalf("got %T (%v), want *transport.CapabilityUnsupportedError", err, err)
	}
}
