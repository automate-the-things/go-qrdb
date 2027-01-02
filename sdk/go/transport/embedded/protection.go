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
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// WithProtectionReporter injects the source of the protection reports
// (TenantProtectionReport, VolumePoolProtectionReport). The reporter
// authorizes nobody; this transport checks the caller before every read of it.
func WithProtectionReporter(reporter *protection.Reporter) Option {
	return func(t *Transport) {
		t.protection = reporter
	}
}

// TenantProtectionReport reports how a tenant's store is protected. It needs
// the permission of TenantBarrierStatus on that tenant and, like it, answers
// while the tenant's barrier is sealed.
func (t *Transport) TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error) {
	ctx, err := t.admit(ctx, "TenantProtectionReport")
	if err != nil {
		return nil, err
	}
	if err := t.authorizeTenantBarrierSealedOp(ctx, tenantID, permission.TenantBarrierStatus); err != nil {
		return nil, err
	}
	if t.protection == nil {
		return nil, &NilServiceError{Service: "protection.Reporter"}
	}
	report, err := t.protection.TenantStore(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return protectionReport(report), nil
}

// VolumePoolProtectionReport reports how a volume pool's volumes are protected
// on this node. It needs the permission of GetPool.
func (t *Transport) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	ctx, err := t.admit(ctx, "VolumePoolProtectionReport")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "VolumePoolProtectionReport"); err != nil {
		return nil, err
	}
	if t.protection == nil {
		return nil, &NilServiceError{Service: "protection.Reporter"}
	}
	if t.protection.VolumePools == nil {
		return nil, &NilServiceError{Service: "volume.Service"}
	}
	if t.protection.VolumeProviders == nil {
		return nil, &NilServiceError{Service: "volume.Registry"}
	}
	report, err := t.protection.VolumePool(ctx, pool)
	if err != nil {
		return nil, err
	}
	return protectionReport(report), nil
}

// protectionReport converts a node's report to its client form.
func protectionReport(r *protection.Report) *transport.ProtectionReport {
	out := &transport.ProtectionReport{
		Tenant:     r.Subject.Tenant,
		VolumePool: r.Subject.VolumePool,
		NodeID:     r.NodeID,
		Barrier: transport.BarrierProtection{
			Scope:    string(r.Barrier.Scope),
			Strategy: string(r.Barrier.Strategy),
			KeyRef:   r.Barrier.KeyRef,
			Custody:  r.Barrier.Custody,
			OpenedBy: r.Barrier.OpenedBy,
		},
		Encrypted:    r.Encrypted,
		VolumeCipher: r.VolumeCipher,
	}
	if r.RaftLog != nil {
		out.RaftLog = &transport.RaftLogProtection{Encrypted: r.RaftLog.Encrypted}
	}
	if r.Credentials != nil {
		out.Credentials = &transport.CredentialProtection{
			Backend:  r.Credentials.Backend,
			Provider: r.Credentials.Provider,
			Custody:  string(r.Credentials.Custody),
		}
	}
	return out
}
