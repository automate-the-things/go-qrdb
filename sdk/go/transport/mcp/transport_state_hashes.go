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

var _ transport.ReplicaStateHasher = (*Transport)(nil)

// StateHashes returns the applied index and state digest of every replica
// the connected node runs whose shard is in shardIDs (every shard when
// empty), by calling the qrdb_state_hashes MCP tool.
func (t *Transport) StateHashes(ctx context.Context, shardIDs []uint64) (*transport.StateHashesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	var args map[string]any
	if len(shardIDs) > 0 {
		args = map[string]any{"shard_ids": shardIDs}
	}
	text, err := t.callTool(ctx, "qrdb_state_hashes", args)
	if err != nil {
		return nil, err
	}
	out := &transport.StateHashesResponse{}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		return nil, &transport.RequestError{Method: "StateHashes", Err: &jsonDecodeError{Err: err}}
	}
	if out.Replicas == nil {
		out.Replicas = []transport.ReplicaStateHash{}
	}
	return out, nil
}
