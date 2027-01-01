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
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// PlanRequest is a plan a tenant has asked for and that is not in force. It
// waits on the tenant's record for an administrator.
type PlanRequest struct {
	// Plan is the id of the plan asked for.
	Plan string `json:"plan"`
	// Quotas and Entitlements are the values asked for, where the request
	// gives its own.
	Quotas       *quota.Quotas       `json:"quotas,omitempty"`
	Entitlements *quota.Entitlements `json:"entitlements,omitempty"`
	RequestedAt  time.Time           `json:"requested_at"`
}

// planRecord is what both tenant services need to write and read the part of a
// tenant's record that the layers above go-qrdb own.
type planRecord struct {
	// dimensions names every limit and entitlement of the deployment. Nil
	// knows go-qrdb's own only.
	dimensions *quota.Registry
	// planRecordRequired is nil once every member keeps that part of the
	// record when it writes one. A nil check gates nothing.
	planRecordRequired func() error
}

// PlanRecordWiring is implemented by the tenant service NewKVTenantService
// returns, so the server can wire what WithPlanRecord gives on a service it
// builds without options.
type PlanRecordWiring interface {
	SetPlanRecord(dimensions *quota.Registry, required func() error)
}

var _ PlanRecordWiring = (*kvTenantService)(nil)

// SetPlanRecord implements PlanRecordWiring; see WithPlanRecord.
func (p *planRecord) SetPlanRecord(dimensions *quota.Registry, required func() error) {
	p.dimensions, p.planRecordRequired = dimensions, required
}

// WithPlanRecord gives the service the dimensions of the deployment, which
// decide the names a tenant's limits and entitlements may have, and the
// activation check of the record fields that hold the layers' values: while
// required returns an error (the composer's feature.NotActiveError), a write
// with such a value is refused with it. A nil dimensions knows go-qrdb's own
// names only, and a nil check gates nothing.
func WithPlanRecord(dimensions *quota.Registry, required func() error) TenantServiceOption {
	return func(s *TenantService) { s.SetPlanRecord(dimensions, required) }
}

// registry returns the dimensions of the deployment.
func (p *planRecord) registry() *quota.Registry {
	if p.dimensions == nil {
		return &quota.Registry{}
	}
	return p.dimensions
}

// admitLayers refuses a write of the layers' values under names while the
// feature is not active, and every name a value cannot be given for.
func (p *planRecord) admitLayers(names []string, kinds ...quota.DimensionKind) error {
	if len(names) == 0 {
		return nil
	}
	if p.planRecordRequired != nil {
		if err := p.planRecordRequired(); err != nil {
			return err
		}
	}
	return p.checkLayerNames(names, kinds...)
}

// checkLayerNames refuses, for every name of names, one that is not a layer's
// dimension of one of kinds. A layer's name nobody registered has no kind to
// compare.
func (p *planRecord) checkLayerNames(names []string, kinds ...quota.DimensionKind) error {
	registry := p.registry()
	var refused error
	for _, name := range names {
		d, registered, err := registry.Limitable(name)
		switch {
		case err != nil:
			refused = errors.Join(refused, err)
		case !strings.Contains(name, "."):
			refused = errors.Join(refused, &quota.DimensionNameError{Name: name, Reason: "a limit of go-qrdb's own has its own field"})
		case registered && !slices.Contains(kinds, d.Kind):
			refused = errors.Join(refused, &quota.DimensionNameError{Name: name, Reason: "the dimension is a " + string(d.Kind)})
		}
	}
	return refused
}

// admitQuotaLayers and admitEntitlementLayers are admitLayers for a write of a
// tenant's limits and of its entitlements.
func (p *planRecord) admitQuotaLayers(quotas *quota.Quotas) error {
	return p.admitLayers(slices.Sorted(maps.Keys(quotas.Layers)), quota.DimensionQuota)
}

func (p *planRecord) admitEntitlementLayers(entitlements *quota.Entitlements) error {
	return p.admitLayers(slices.Sorted(maps.Keys(entitlements.Layers)), quota.DimensionSwitch, quota.DimensionSet)
}

// checkDefaultLayers refuses a default of the deployment under a name a value
// cannot be given for. Either argument may be nil.
func (p *planRecord) checkDefaultLayers(quotas *quota.Quotas, entitlements *quota.Entitlements) error {
	var refused error
	if quotas != nil {
		refused = p.checkLayerNames(slices.Sorted(maps.Keys(quotas.Layers)), quota.DimensionQuota)
	}
	if entitlements != nil {
		refused = errors.Join(refused,
			p.checkLayerNames(slices.Sorted(maps.Keys(entitlements.Layers)), quota.DimensionSwitch, quota.DimensionSet))
	}
	return refused
}

// admitGrant refuses a create of the tenant id under grant, before anything is
// written: while a member could drop the plan from the record, when a value of
// the grant has a name none can be given for, and when the plan does not allow
// isolation. A nil grant is a create under no plan.
func (p *planRecord) admitGrant(id string, isolation IsolationType, grant *quota.Grant) error {
	if grant == nil {
		return nil
	}
	if p.planRecordRequired != nil {
		if err := p.planRecordRequired(); err != nil {
			return err
		}
	}
	if err := p.checkDefaultLayers(grant.Quotas, grant.Entitlements); err != nil {
		return err
	}
	if grant.Entitlements == nil || grant.Entitlements.AllowsIsolation(string(isolation)) {
		return nil
	}
	return &quota.EntitlementError{TenantID: id, Mode: string(isolation)}
}

// grantedRecord is the record of a tenant that has the limits of grant and
// nothing else; nil for a nil grant.
func grantedRecord(grant *quota.Grant) *TenantInfo {
	if grant == nil {
		return nil
	}
	return &TenantInfo{Quotas: grant.Quotas}
}

// applyGrant writes grant on the record of a tenant being created. The use the
// record already counts stays.
func (i *TenantInfo) applyGrant(grant *quota.Grant) {
	if grant == nil {
		return
	}
	i.Plan, i.Entitlements = grant.Plan, grant.Entitlements
	if grant.Quotas == nil {
		return
	}
	used := i.Quotas
	if used == nil {
		used = &quota.Quotas{}
	}
	limits := keepUsage(grant.Quotas, used)
	limits.CurrentLayers = nil
	i.Quotas = limits
}

// createEntitlements returns what the tenant id being created is granted: by
// grant, or by the deployment's defaults where that gives none.
func (s *TenantService) createEntitlements(ctx context.Context, id string, grant *quota.Grant) (*quota.Entitlements, error) {
	if grant != nil && grant.Entitlements != nil {
		return grant.Entitlements, nil
	}
	return s.effectiveEntitlements(ctx, id)
}

// checkCreateIsolation and checkCreateFeature are CheckIsolation and
// CheckFeature for a tenant that has no record yet.
func (s *TenantService) checkCreateIsolation(ctx context.Context, id string, grant *quota.Grant, mode string) error {
	ents, err := s.createEntitlements(ctx, id, grant)
	if err != nil {
		return err
	}
	if !ents.AllowsIsolation(mode) {
		return &quota.EntitlementError{TenantID: id, Mode: mode}
	}
	return nil
}

func (s *TenantService) checkCreateFeature(ctx context.Context, id string, grant *quota.Grant, feature string) error {
	ents, err := s.createEntitlements(ctx, id, grant)
	if err != nil {
		return err
	}
	if !ents.AllowsFeature(feature) {
		return &quota.EntitlementError{TenantID: id, Feature: feature}
	}
	return nil
}

// markNotEnforced sets info.NotEnforced: the names of the layers' values on
// the record that nobody in this deployment registered.
func (p *planRecord) markNotEnforced(info *TenantInfo) {
	info.NotEnforced = nil
	var names []string
	if info.Quotas != nil {
		names = slices.AppendSeq(names, maps.Keys(info.Quotas.Layers))
	}
	if info.Entitlements != nil {
		names = slices.AppendSeq(names, maps.Keys(info.Entitlements.Layers))
	}
	if len(names) == 0 {
		return
	}
	registry := p.registry()
	names = slices.DeleteFunc(names, func(name string) bool {
		_, registered := registry.Lookup(name)
		return registered
	})
	slices.Sort(names)
	info.NotEnforced = slices.Compact(names)
}

// mergeLayers returns stored with the values of given set over it, in a map of
// its own. A name that given leaves out keeps its value: the writer may not
// know the layer it belongs to.
func mergeLayers[V any](stored, given map[string]V) map[string]V {
	if len(stored)+len(given) == 0 {
		return nil
	}
	merged := make(map[string]V, len(stored)+len(given))
	maps.Copy(merged, stored)
	maps.Copy(merged, given)
	return merged
}
