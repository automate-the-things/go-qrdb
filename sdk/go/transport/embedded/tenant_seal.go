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

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sealconv"
)

// TenantBarrierSeal seals a per-tenant barrier by delegating to the
// configured TenantServicer.
func (t *Transport) TenantBarrierSeal(ctx context.Context, req *transport.TenantBarrierSealRequest) error {
	ctx, err := t.admit(ctx, "TenantBarrierSeal")
	if err != nil {
		return err
	}
	if t.tenantSvc == nil {
		return &NilServiceError{Service: "TenantServicer"}
	}
	if req == nil {
		return &NilRequestError{Method: "TenantBarrierSeal"}
	}
	if err := t.authorizeTenantTarget(ctx, req.TenantID, permission.TenantBarrierSeal); err != nil {
		return err
	}
	return t.tenantSvc.TenantBarrierSeal(ctx, req.TenantID)
}

// TenantBarrierStatus reports the current sealed/initialized state for a
// per-tenant barrier by delegating to the configured TenantServicer.
func (t *Transport) TenantBarrierStatus(ctx context.Context, req *transport.TenantBarrierStatusRequest) (*transport.TenantBarrierStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantBarrierStatus")
	if err != nil {
		return nil, err
	}
	if t.tenantSvc == nil {
		return nil, &NilServiceError{Service: "TenantServicer"}
	}
	if req == nil {
		return nil, &NilRequestError{Method: "TenantBarrierStatus"}
	}
	if err := t.authorizeTenantBarrierSealedOp(ctx, req.TenantID, permission.TenantBarrierStatus); err != nil {
		return nil, err
	}
	status, err := t.tenantSvc.TenantBarrierStatus(ctx, req.TenantID)
	if err != nil {
		return nil, err
	}
	return &transport.TenantBarrierStatusResponse{
		TenantID:        status.TenantID,
		Sealed:          status.Sealed,
		Initialized:     status.Initialized,
		Strategy:        status.Strategy,
		HardwareBacked:  status.HardwareBacked,
		ShamirThreshold: status.ShamirThreshold,
		ShamirTotal:     status.ShamirTotal,
		ClusterSeal:     sealconv.FromReport(status.ClusterSeal),
		KeyFingerprint:  status.KeyFingerprint,
		Nodes:           barrierNodesFromTenant(status.Nodes),
		NodesUnreadable: status.NodesUnreadable,
		KeyProvider:     barrierKeyProviderFromTenant(status.KeyProvider),
	}, nil
}

// barrierKeyProviderFromTenant converts the last key provider attempt of a
// tenant barrier.
func barrierKeyProviderFromTenant(kp *tenant.BarrierKeyProviderStatus) *transport.TenantBarrierKeyProvider {
	if kp == nil {
		return nil
	}
	return &transport.TenantBarrierKeyProvider{
		Outcome:     kp.Outcome,
		Custody:     kp.Custody,
		AttemptedAt: kp.AttemptedAt.UTC(),
	}
}

// barrierNodesFromTenant converts the nodes serving a tenant barrier.
func barrierNodesFromTenant(nodes []tenant.BarrierNode) []transport.TenantBarrierNode {
	if len(nodes) == 0 {
		return nil
	}
	out := make([]transport.TenantBarrierNode, len(nodes))
	for i, n := range nodes {
		out[i] = transport.TenantBarrierNode{Node: n.Node, Endpoints: n.Endpoints, Local: n.Local}
	}
	return out
}
