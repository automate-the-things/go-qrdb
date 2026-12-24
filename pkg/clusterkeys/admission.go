// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
