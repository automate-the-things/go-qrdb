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

// nodeCompactionResult is the result of the qrdb_node_compaction and
// qrdb_update_node_compaction tools. An absent compaction is no policy.
type nodeCompactionResult struct {
	Compaction *transport.DatabaseCompactionConfig `json:"compaction,omitempty"`
}

// NodeCompaction returns the platform's node-keyspace compaction policy by
// calling the qrdb_node_compaction MCP tool.
func (t *Transport) NodeCompaction(ctx context.Context) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	text, err := t.callTool(ctx, "qrdb_node_compaction", nil)
	if err != nil {
		return nil, err
	}
	return decodeNodeCompaction("NodeCompaction", text)
}

// SetNodeCompaction sets the platform's node-keyspace compaction policy by
// calling the qrdb_update_node_compaction MCP tool. A nil or mode-less policy
// turns it off.
func (t *Transport) SetNodeCompaction(ctx context.Context, policy *transport.DatabaseCompactionConfig) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	args := map[string]any{}
	if policy != nil && policy.Mode != "" {
		args["mode"] = policy.Mode
		if policy.RetainRevisions != 0 {
			args["retainRevisions"] = policy.RetainRevisions
		}
		if policy.RetainPeriod != "" {
			args["retainPeriod"] = policy.RetainPeriod
		}
	}
	text, err := t.callTool(ctx, "qrdb_update_node_compaction", args)
	if err != nil {
		return nil, err
	}
	return decodeNodeCompaction("SetNodeCompaction", text)
}

func decodeNodeCompaction(method, text string) (*transport.DatabaseCompactionConfig, error) {
	var out nodeCompactionResult
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return nil, &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: err}}
	}
	return out.Compaction, nil
}
