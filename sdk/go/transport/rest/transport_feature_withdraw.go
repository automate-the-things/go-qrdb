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

package rest

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var _ transport.FeatureWithdrawer = (*Transport)(nil)

// WithdrawFeature has the connected node's system-shard replica withdraw the
// named cluster feature's activation and returns the feature's decision
// record. Maps to POST /admin/features/withdraw.
func (t *Transport) WithdrawFeature(ctx context.Context, feature string) (*transport.FeatureWithdrawal, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	out := &transport.FeatureWithdrawal{}
	req := transport.FeatureWithdrawRequest{Feature: feature}
	if err := t.postJSONDecode(ctx, "WithdrawFeature", "/admin/features/withdraw", req, out); err != nil {
		return nil, err
	}
	return out, nil
}
