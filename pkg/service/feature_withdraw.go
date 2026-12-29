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

package service

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// Cluster feature withdrawal
//
// The operator's rollback of an activation that has not committed
// (go-qrdb#2124): this node's system-shard replica withdraws the feature
// through its feature gate (featuregate.Gate.Withdraw), so the cluster can
// roll back to a release without it. A feature whose activation committed
// is refused with *featuregate.WithdrawActivatedError, and one this binary
// does not gate with *featuregate.UnknownFeatureError.
//
// It is a cross-scope write: the admin:feature_withdraw permission is
// ScopeCross, and the service refuses a caller bound to any tenant but the
// system tenant as well, as StateHashes does.
// ---------------------------------------------------------------------------

// FeatureWithdrawer is implemented by an AdminServicer that can withdraw a
// cluster feature's activation. It is a capability interface for the reason
// ReplicaStateHasher is one: the transports type-assert for it.
type FeatureWithdrawer interface {
	// WithdrawFeature withdraws f's activation on behalf of this node's
	// system-shard replica and returns the decision record that stands.
	WithdrawFeature(ctx context.Context, f feature.Feature) (*FeatureWithdrawal, error)
}

// FeatureWithdrawHost is implemented by a Host whose feature gate can
// withdraw an activation (the raft HostAdapter).
type FeatureWithdrawHost interface {
	WithdrawFeature(ctx context.Context, f feature.Feature) (featuregate.DecisionRecord, error)
}

// FeatureWithdrawal is the decision record of a feature after a withdrawal.
type FeatureWithdrawal struct {
	// NodeID is the answering node's host ID.
	NodeID string `json:"node_id"`

	// Feature is the withdrawn feature.
	Feature string `json:"feature"`

	// Decision is the state of the feature's decision record: "withdrawn".
	Decision string `json:"decision"`

	// WithdrawnBy lists the system-shard replicas that withdrew the feature,
	// in the order they did; it names this node's replica.
	WithdrawnBy []uint64 `json:"withdrawn_by"`
}

// FeatureWithdrawUnsupportedError is returned when the node cannot withdraw
// a feature: its AdminServicer does not implement FeatureWithdrawer, or its
// host runs no feature gate (a standalone node, whose one binary gates
// nothing).
type FeatureWithdrawUnsupportedError struct{}

// Error returns a human-readable description.
func (e *FeatureWithdrawUnsupportedError) Error() string {
	return "service: this node runs no cluster feature gate, so it has no feature activation to withdraw"
}

var _ FeatureWithdrawer = (*AdminService)(nil)

// WithdrawFeature implements FeatureWithdrawer.
func (s *AdminService) WithdrawFeature(ctx context.Context, f feature.Feature) (*FeatureWithdrawal, error) {
	if _, err := tenant.EffectiveTenant(ctx, tenantid.System, "withdraw a cluster feature"); err != nil {
		return nil, err
	}
	host, ok := s.host.(FeatureWithdrawHost)
	if !ok {
		return nil, &FeatureWithdrawUnsupportedError{}
	}
	rec, err := host.WithdrawFeature(ctx, f)
	if err != nil {
		if _, ungated := errors.AsType[*featuregate.UngatedError](err); ungated {
			return nil, &FeatureWithdrawUnsupportedError{}
		}
		return nil, err
	}
	return &FeatureWithdrawal{
		NodeID:      s.host.ID(),
		Feature:     string(rec.Feature),
		Decision:    string(rec.State),
		WithdrawnBy: rec.WithdrawnBy,
	}, nil
}
