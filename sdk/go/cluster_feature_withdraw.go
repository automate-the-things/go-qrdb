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

package sdk

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// WithdrawFeature has the node this client talks to withdraw, on its
// system-shard replica, the activation of the named cluster feature, and
// returns the feature's decision record: decision "withdrawn" and the
// replicas that withdrew. Withdrawal rolls back an activation that has not
// committed -- a mixed-release cluster where the round is waiting on a node
// that will not upgrade -- so the feature never turns on. A committed
// activation is permanent and is refused with
// *featuregate.WithdrawActivatedError; a feature the node's binary does not
// gate is refused with *featuregate.UnknownFeatureError. Only the system
// tenant may withdraw (admin:feature_withdraw).
//
// It delegates to transport.FeatureWithdrawer, which every transport
// implements. A wire transport carries either refusal as a
// *transport.RequestError whose Reason is featuregate.ReasonWithdrawActivated
// or featuregate.ReasonUnknownFeature; this method rebuilds the typed error
// from its metadata, so errors.As matches on every transport alike. A
// transport without the capability, like a server without it, answers
// *transport.CapabilityUnsupportedError: callers check that one type.
func (cc *ClusterClient) WithdrawFeature(ctx context.Context, feature string) (*transport.FeatureWithdrawal, error) {
	withdrawer, ok := cc.admin.(transport.FeatureWithdrawer)
	if !ok {
		return nil, &transport.CapabilityUnsupportedError{Message: "the transport does not support withdrawing a cluster feature (WithdrawFeature)"}
	}
	resp, err := withdrawer.WithdrawFeature(ctx, feature)
	if err != nil {
		return nil, featureWithdrawError(err)
	}
	return resp, nil
}

// featureWithdrawError rebuilds the typed featuregate refusal from a wire
// transport's FEATURE_WITHDRAW_ACTIVATED or FEATURE_UNKNOWN refusal and
// returns every other error unchanged. A refusal whose metadata names no
// feature is returned as sent: nothing is invented in place of fields the
// server did not send.
func featureWithdrawError(err error) error {
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		return err
	}
	switch reqErr.Reason {
	case featuregate.ReasonWithdrawActivated:
		if rebuilt := featuregate.WithdrawActivatedFromMetadata(reqErr.Metadata); rebuilt.Feature != "" {
			return rebuilt
		}
	case featuregate.ReasonUnknownFeature:
		if rebuilt := featuregate.UnknownFeatureFromMetadata(reqErr.Metadata); rebuilt.Feature != "" {
			return rebuilt
		}
	}
	return err
}
