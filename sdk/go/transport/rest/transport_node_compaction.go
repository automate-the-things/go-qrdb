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

package rest

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// nodeCompactionBody is the request and response body of
// /admin/node-compaction. An absent compaction is no policy.
type nodeCompactionBody struct {
	Compaction *transport.DatabaseCompactionConfig `json:"compaction,omitempty"`
}

// NodeCompaction returns the platform's node-keyspace compaction policy.
// Maps to GET /admin/node-compaction.
func (t *Transport) NodeCompaction(ctx context.Context) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	var out nodeCompactionBody
	if err := t.getJSONDecode(ctx, "NodeCompaction", "/admin/node-compaction", &out); err != nil {
		return nil, err
	}
	return out.Compaction, nil
}

// SetNodeCompaction sets the platform's node-keyspace compaction policy; nil
// turns it off. Maps to PUT /admin/node-compaction.
func (t *Transport) SetNodeCompaction(ctx context.Context, policy *transport.DatabaseCompactionConfig) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	var out nodeCompactionBody
	if err := t.putJSONDecode(ctx, "SetNodeCompaction", "/admin/node-compaction", nodeCompactionBody{Compaction: policy}, &out); err != nil {
		return nil, err
	}
	return out.Compaction, nil
}
