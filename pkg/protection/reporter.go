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

package protection

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// errKeyRefUnconfirmed refuses a report on a barrier that was keyed under a
// key reference its init statement does not confirm: what the statement says,
// or that there is none, is not what the barrier is sealed under.
var errKeyRefUnconfirmed = errors.New("protection: the init statement does not confirm the key reference the barrier was keyed under")

// tenantSource is a tenant's record and the live status of its own barrier.
// *tenant.TenantService satisfies it.
type tenantSource interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	TenantBarrierStatus(ctx context.Context, tenantID string) (*tenant.TenantBarrierStatus, error)
}

// initTermsSource reads a tenant barrier's verified init statement.
// tenant.BarrierInitBook satisfies it.
type initTermsSource interface {
	TenantInit(ctx context.Context, tenantID string) (terms tenant.BarrierInitTerms, found bool, err error)
}

// barrierSource is a barrier's live status. *seal.StorageBarrier satisfies it.
type barrierSource interface {
	Status() *seal.BarrierStatus
}

// Reporter computes protection reports from this node's live state. Set every
// field before the first read; a Reporter is then safe for concurrent use. It
// authorizes nobody: its caller checks who may read the report.
type Reporter struct {
	// NodeID names this node in every report.
	NodeID string

	// Tenants is the node's tenant service.
	Tenants tenantSource

	// InitBook is the book of init statements the tenant service claims in.
	InitBook initTermsSource

	// NodeBarrier is the node barrier.
	NodeBarrier barrierSource

	// VolumePools is the catalog of volume pools.
	VolumePools poolSource

	// VolumeProviders are the volume providers this node opens pools with.
	VolumeProviders providerSource

	// VolumeKeys is the key provider the node was composed with
	// (seal.WithVolumeKeyProvider). Nil means none was: volume keys derive
	// from the node barrier.
	VolumeKeys volume.KeyProvider

	// RaftLog is the node's Raft log, whose shared WAL is written through
	// NodeBarrier. Nil on a node that runs none.
	RaftLog *database.RaftWAL

	// RaftShards lists the shards of a tenant's own store. Without it the
	// reports of tenants that have one do not state an encrypted-format log.
	RaftShards raftShardSource

	// Credentials is the node's credential service, from which every tenant's
	// is derived. Unset, a report does not state the credential store. A tenant
	// without a barrier of its own has no credential store, so its report
	// states none either; the system tenant's is the node's.
	Credentials credentialSource
}

// TenantStore reports how tenantID's store is protected: by the tenant's own
// barrier when it has one (tenant.IAMBehindTenantBarrier), else by the node
// barrier. A sealed barrier is reported like an open one. An init statement
// that cannot be read or verified, or that does not confirm the key reference
// the barrier was keyed under, is an error, never a report without the key
// reference.
func (r *Reporter) TenantStore(ctx context.Context, tenantID string) (*Report, error) {
	info, err := r.Tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	report := &Report{Subject: Subject{Tenant: tenantID}, NodeID: r.NodeID}
	if !tenant.IAMBehindTenantBarrier(info.IsolationType) {
		report.Barrier, err = r.nodeBarrier()
	} else {
		report.Barrier, err = r.tenantBarrier(ctx, tenantID)
	}
	if err != nil {
		return nil, err
	}
	report.RaftLog = r.raftLog(tenantID, info.IsolationType)
	report.Credentials = r.credentialStore(tenantID, info.IsolationType)
	return report, nil
}

// nodeBarrier reports the node barrier. Nothing records a key reference for
// it: it opens before the store that holds the init statements, under a
// strategy chosen by name.
func (r *Reporter) nodeBarrier() (BarrierProtection, error) {
	strategy := r.NodeBarrier.Status().Strategy
	custody, err := namedStrategyCustody(strategy)
	if err != nil {
		return BarrierProtection{}, err
	}
	return BarrierProtection{Scope: clusterseal.NodeBarrier(), Strategy: strategy, Custody: custody}, nil
}

// tenantBarrier reports tenantID's own barrier. The strategy is the barrier's
// live one, which a change of strategy moves away from the init statement's;
// the statement names it only while this node holds no key of the barrier.
func (r *Reporter) tenantBarrier(ctx context.Context, tenantID string) (BarrierProtection, error) {
	status, err := r.Tenants.TenantBarrierStatus(ctx, tenantID)
	if err != nil {
		return BarrierProtection{}, err
	}
	terms, _, err := r.InitBook.TenantInit(ctx, tenantID)
	if err != nil {
		return BarrierProtection{}, &tenant.BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	}
	if !keyRefConfirmed(status.KeyProvider, terms.KeyRef) {
		return BarrierProtection{}, &tenant.BarrierError{TenantID: tenantID, Op: "protection report", Err: errKeyRefUnconfirmed}
	}
	out := BarrierProtection{
		Scope:    clusterseal.TenantBarrier(tenantID),
		Strategy: seal.StrategyID(status.Strategy),
		KeyRef:   terms.KeyRef,
	}
	if out.Strategy == "" {
		out.Strategy = terms.StrategyID
	}
	switch {
	case status.KeyProvider != nil:
		// The provider that released the key declared its custody.
		out.Custody = status.KeyProvider.Custody
	case out.KeyRef == "":
		out.Custody, err = namedStrategyCustody(out.Strategy)
	}
	if err != nil {
		return BarrierProtection{}, err
	}
	return out, nil
}

// keyRefConfirmed reports whether keyRef, from the barrier's init statement,
// is the reference the barrier was keyed under. A barrier has a provider
// status only when its owner named a reference, and one of the provider's own
// outcomes only while the statement names the same terms.
func keyRefConfirmed(provider *tenant.BarrierKeyProviderStatus, keyRef string) bool {
	if provider == nil {
		return true
	}
	switch seal.BarrierKeyOutcome(provider.Outcome) {
	case seal.BarrierKeyReleased, seal.BarrierKeyRefused, seal.BarrierKeyUnavailable:
		return keyRef != ""
	}
	return false
}

// namedStrategyCustody returns the custody of a key sealed by a strategy
// chosen by name, without a key reference; empty for no strategy.
func namedStrategyCustody(id seal.StrategyID) (string, error) {
	if id == "" {
		return "", nil
	}
	terms, err := namedStrategyTerms(id)
	if err != nil {
		return "", err
	}
	return terms.Custody.String(), nil
}

// namedStrategyTerms returns what a strategy chosen by name needs and who
// holds its key. The answer is package seal's: its default provider is asked
// over a registry that knows only id and builds nothing, so a report opens no
// device.
func namedStrategyTerms(id seal.StrategyID) (seal.BarrierKeyStrategy, error) {
	registry := seal.NewStrategyRegistry()
	if err := registry.Register(id, func() (seal.SealingStrategy, error) { return nil, nil }); err != nil {
		return seal.BarrierKeyStrategy{}, err
	}
	return seal.NewBarrierKeyProvider(registry).BarrierStrategy(context.Background(), seal.BarrierKeyRequest{StrategyID: id})
}
