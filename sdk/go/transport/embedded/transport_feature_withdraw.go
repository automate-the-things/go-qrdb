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
