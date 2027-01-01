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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var _ transport.FeatureWithdrawer = (*Transport)(nil)

// WithdrawFeature has the embedded node's system-shard replica withdraw the
// named cluster feature's activation and returns the feature's decision
// record, through the embedded admin service. The service refuses a context
// bound to any tenant but the system tenant. An admin service without the
// capability is refused with *transport.CapabilityUnsupportedError, the error
// every network transport reconstitutes from its "unimplemented" status.
func (t *Transport) WithdrawFeature(ctx context.Context, name string) (*transport.FeatureWithdrawal, error) {
	ctx, err := t.admit(ctx, "WithdrawFeature")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "WithdrawFeature"); err != nil {
		return nil, err
	}
	withdrawer, ok := t.adminSvc.(service.FeatureWithdrawer)
	if !ok {
		return nil, &transport.CapabilityUnsupportedError{Message: (&service.FeatureWithdrawUnsupportedError{}).Error()}
	}
	resp, err := withdrawer.WithdrawFeature(ctx, feature.Feature(name))
	if err != nil {
		return nil, translateError(err)
	}
	return &transport.FeatureWithdrawal{
		NodeID:      resp.NodeID,
		Feature:     resp.Feature,
		Decision:    resp.Decision,
		WithdrawnBy: resp.WithdrawnBy,
	}, nil
}
