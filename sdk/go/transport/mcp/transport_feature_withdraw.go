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

package mcp

import (
	"context"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var _ transport.FeatureWithdrawer = (*Transport)(nil)

// WithdrawFeature has the connected node's system-shard replica withdraw the
// named cluster feature's activation and returns the feature's decision
// record, by calling the qrdb_feature_withdraw MCP tool.
func (t *Transport) WithdrawFeature(ctx context.Context, feature string) (*transport.FeatureWithdrawal, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	text, err := t.callTool(ctx, "qrdb_feature_withdraw", map[string]any{"feature": feature})
	if err != nil {
		return nil, err
	}
	out := &transport.FeatureWithdrawal{}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		return nil, &transport.RequestError{Method: "WithdrawFeature", Err: &jsonDecodeError{Err: err}}
	}
	return out, nil
}
