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

package tenant

import (
	"context"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
)

// This file holds the cluster sealing half of the tenant barrier: who may seal
// and unseal a tenant's barrier, and how a tenant seal reaches every node once
// the cluster has activated cluster-seal (docs/barrier-seal/architecture.md,
// "Sealing in a cluster").

// WithClusterSealer makes a tenant seal and seal vote reach every node once
// the cluster has activated cluster-seal, and makes an unseal clear the
// tenant's cluster seal record. Without it every seal is node-local.
func WithClusterSealer(s clusterseal.Sealer) TenantServiceOption {
	return func(svc *TenantService) { svc.sealer = s }
}

// enforceTenantOwner refuses every caller but the target tenant itself: a
// tenant's barrier is sealed, unsealed and voted on by that tenant's own
// administrators, and by no one else -- the platform operator included.
// Unlike enforceTenantScope it has no system-tenant lift.
func enforceTenantOwner(ctx context.Context, targetTenantID, op string) error {
	if caller := FromContext(ctx); caller == targetTenantID {
		return nil
	}
	return &TenantScopeError{
		CallerTenantID: FromContext(ctx),
		TargetTenantID: targetTenantID,
		Op:             op,
	}
}

// clearClusterSeal ends the seal of tenantID's barrier after this node has
// unsealed it on an authorized request: the cluster seal record, where
// cluster-seal is active, and this node's owner-seal record. If either cannot
// be cleared the barrier is sealed again here, so this node never serves a
// tenant whose record still says sealed. The owner lock is held.
func (s *TenantService) clearClusterSeal(ctx context.Context, tenantID string) error {
	if clusterseal.ActiveIn(s.sealer) {
		if _, err := s.sealer.Clear(ctx, clusterseal.TenantBarrier(tenantID), clusterseal.PrincipalFrom(ctx)); err != nil {
			return s.sealAgain(tenantID, "clear-cluster-seal", err)
		}
	}
	if err := s.removeOwnerSeal(ctx, tenantID); err != nil {
		return s.sealAgain(tenantID, "clear-owner-seal", err)
	}
	s.unattended.retryNow(tenantID)
	return nil
}

// sealAgain seals tenantID's barrier after an unseal whose seal record op
// could not clear, and returns that failure.
func (s *TenantService) sealAgain(tenantID, op string, cause error) error {
	if err := s.registry.SealTenant(tenantID); err != nil {
		s.logger.Error("tenant barrier could not be sealed again after a failed unseal",
			slog.String("tenant_id", tenantID), slog.String("op", op), slog.Any("error", err))
	}
	return &BarrierError{TenantID: tenantID, Op: op, Err: cause}
}

// sealTenant seals tenantID's barrier for its owner: cluster-wide through the
// sealer when active, on this node only otherwise. A node-local seal is
// recorded first (owner_seal.go), so a restart does not undo it: a record that
// cannot be written leaves the barrier unsealed. The owner lock is held.
func (s *TenantService) sealTenant(ctx context.Context, tenantID string) error {
	s.ownerIntents.sealed(tenantID)
	if !clusterseal.ActiveIn(s.sealer) {
		if err := s.recordOwnerSeal(ctx, tenantID); err != nil {
			return err
		}
		if err := s.registry.SealTenant(tenantID); err != nil {
			return err
		}
		// A node-local seal ends the tenant's open streams and SQL sessions,
		// as a cluster seal does -- after the barrier is sealed, so a stream
		// opening between the two finds it refused.
		if streams := clusterseal.StreamsOf(s.sealer); streams != nil {
			streams.EndTenant(tenantID, &clusterseal.SealedError{Barrier: clusterseal.TenantBarrier(tenantID)})
		}
		return nil
	}
	_, err := s.sealer.Seal(ctx, clusterseal.TenantBarrier(tenantID), clusterseal.PrincipalFrom(ctx))
	return err
}
