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
	"net/url"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var _ transport.ReplicaStateHasher = (*Transport)(nil)

// StateHashes returns the applied index and state digest of every replica
// the connected node runs whose shard is in shardIDs (every shard when
// empty). Maps to GET /admin/state-hashes, one shard parameter per ID.
func (t *Transport) StateHashes(ctx context.Context, shardIDs []uint64) (*transport.StateHashesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	path := "/admin/state-hashes"
	if len(shardIDs) > 0 {
		q := url.Values{}
		for _, id := range shardIDs {
			q.Add("shard", strconv.FormatUint(id, 10))
		}
		path += "?" + q.Encode()
	}
	out := &transport.StateHashesResponse{}
	if err := t.getJSONDecode(ctx, "StateHashes", path, out); err != nil {
		return nil, err
	}
	if out.Replicas == nil {
		out.Replicas = []transport.ReplicaStateHash{}
	}
	return out, nil
}
