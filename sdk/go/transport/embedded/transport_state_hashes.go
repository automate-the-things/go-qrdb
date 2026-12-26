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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var _ transport.ReplicaStateHasher = (*Transport)(nil)

// StateHashes returns the applied index and state digest of every replica
// the embedded node runs whose shard is in shardIDs (every shard when empty),
// through the embedded admin service. The service refuses a context bound to
// any tenant but the system tenant. An admin service without the capability
// is refused with *transport.CapabilityUnsupportedError, the error every
// network transport reconstitutes from its "unimplemented" status.
func (t *Transport) StateHashes(ctx context.Context, shardIDs []uint64) (*transport.StateHashesResponse, error) {
	ctx, err := t.admit(ctx, "StateHashes")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "StateHashes"); err != nil {
		return nil, err
	}
	hasher, ok := t.adminSvc.(service.ReplicaStateHasher)
	if !ok {
		return nil, &transport.CapabilityUnsupportedError{Message: (&service.ReplicaStateHashesUnsupportedError{}).Error()}
	}
	resp, err := hasher.StateHashes(ctx, shardIDs)
	if err != nil {
		return nil, translateError(err)
	}
	return fromServiceStateHashes(resp), nil
}

// fromServiceStateHashes converts the service response, carrying every
// field; a nil response converts to an empty one.
func fromServiceStateHashes(r *service.StateHashesResponse) *transport.StateHashesResponse {
	out := &transport.StateHashesResponse{Replicas: []transport.ReplicaStateHash{}}
	if r == nil {
		return out
	}
	out.NodeID = r.NodeID
	for _, rep := range r.Replicas {
		out.Replicas = append(out.Replicas, transport.ReplicaStateHash{
			TenantID:     rep.TenantID,
			ShardID:      rep.ShardID,
			ReplicaID:    rep.ReplicaID,
			AppliedIndex: rep.AppliedIndex,
			Records:      rep.Records,
			Hash:         rep.Hash,
			Error:        rep.Error,
		})
	}
	return out
}
