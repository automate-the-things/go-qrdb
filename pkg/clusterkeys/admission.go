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

package clusterkeys

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// replicaAdmission answers from a tenant's placement policy whether the node
// holding replica of shardID may serve tenantID (SPEC row
// serving-set-placement).
type replicaAdmission interface {
	// AdmitReplica returns nil when the replica's node may serve the tenant,
	// and the refusal when it may not or cannot be judged. attested reports
	// that the tenant's policy requires attestation, on a refusal too.
	AdmitReplica(ctx context.Context, tenantID string, shardID uint64, replica placement.Replica) (attested bool, err error)
}

// admitDelivery refuses a delivery the tenant's placement policy does not
// allow: one to a node the policy refuses, and any delivery of an owner-sealed
// blob for a tenant whose policy requires attestation
// (*AttestedTenantBlobRefusedError). A nil a enforces nothing.
func admitDelivery(ctx context.Context, a replicaAdmission, target placement.Replica, meta keydelivery.Meta) error {
	if a == nil {
		return nil
	}
	attested, err := a.AdmitReplica(ctx, meta.TenantID, meta.ShardID, target)
	if attested && meta.Mode == keydelivery.ModeSelfManaged {
		return errors.Join(&AttestedTenantBlobRefusedError{Tenant: meta.TenantID, Node: target.NodeID}, err)
	}
	return err
}
