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

package quota

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// reservedPlanID is the id of a plan a tenant defines itself. No plan of a
// catalogue has it.
const reservedPlanID = "custom"

// Why a plan is refused, beside the errors of its dimensions.
var (
	errPlanWithoutID     = errors.New("the id is missing")
	errPlanReservedID    = errors.New("the id " + strconv.Quote(reservedPlanID) + " is reserved")
	errPlanRepeatedID    = errors.New("the id names an earlier plan")
	errPlanWithoutName   = errors.New("the name is missing")
	errPlanRepeatedName  = errors.New("the name is an earlier plan's")
	errPlanWithoutGrace  = errors.New("a paid plan has a grace_time")
	errPlanGraceTime     = errors.New("the grace_time is not a duration of zero or more")
	errPlanKeepingTime   = errors.New("the keeping_time is not a duration of zero or more")
	errPlanMetadataValue = errors.New("the metadata is no JSON object")
)

// Plan is one plan of a deployment. ID, Name, Description, Free and Metadata
// are the fields of the plan object of the Open Service Broker API 2.17, with
// their meaning. A plan has no price.
type Plan struct {
	// ID never changes and never names another plan.
	ID string `json:"id" yaml:"id"`
	// Name is unique in the catalogue.
	Name        string `json:"name" yaml:"name"`
	Description string `json:"description,omitempty" yaml:"description,omitempty"`
	// Free is false for a paid plan. A plan that does not give it is free.
	Free *bool `json:"free,omitempty" yaml:"free,omitempty"`
	// Metadata is for the product on top: go-qrdb returns it as it was given.
	Metadata map[string]any `json:"metadata,omitempty" yaml:"metadata,omitempty"`
	// Quotas and Entitlements hold the values the plan gives, by the name of
	// the dimension, of any layer. A dimension left out has the deployment's
	// default.
	Quotas       map[string]int64            `json:"quotas,omitempty" yaml:"quotas,omitempty"`
	Entitlements map[string]EntitlementValue `json:"entitlements,omitempty" yaml:"entitlements,omitempty"`
	// GraceTime and KeepingTime are Go duration strings ("720h"): what the
	// product on top does after a paid plan lapses. go-qrdb acts on neither.
	// A paid plan has a GraceTime.
	GraceTime   string `json:"grace_time,omitempty" yaml:"grace_time,omitempty"`
	KeepingTime string `json:"keeping_time,omitempty" yaml:"keeping_time,omitempty"`
}

// isFree reports whether the plan is free.
func (p *Plan) isFree() bool {
	return p.Free == nil || *p.Free
}

// check returns every reason the plan is refused for by itself.
func (p *Plan) check(registry *Registry) []error {
	var refused []error
	switch strings.TrimSpace(p.ID) {
	case "":
		refused = append(refused, errPlanWithoutID)
	case reservedPlanID:
		refused = append(refused, errPlanReservedID)
	}
	if strings.TrimSpace(p.Name) == "" {
		refused = append(refused, errPlanWithoutName)
	}
	switch {
	case p.GraceTime == "" && !p.isFree():
		refused = append(refused, errPlanWithoutGrace)
	case !validPlanTime(p.GraceTime):
		refused = append(refused, errPlanGraceTime)
	}
	if !validPlanTime(p.KeepingTime) {
		refused = append(refused, errPlanKeepingTime)
	}
	// A YAML file can hold a value that JSON has none for, such as .nan.
	if _, err := json.Marshal(p.Metadata); err != nil {
		refused = append(refused, errPlanMetadataValue)
	}
	for _, name := range slices.Sorted(maps.Keys(p.Quotas)) {
		if err := registry.checkQuotaValue(name, p.Quotas[name]); err != nil {
			refused = append(refused, err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(p.Entitlements)) {
		if err := registry.checkEntitlementValue(name, p.Entitlements[name]); err != nil {
			refused = append(refused, err)
		}
	}
	return refused
}

// validPlanTime reports whether s is empty or a duration of zero or more.
func validPlanTime(s string) bool {
	if s == "" {
		return true
	}
	d, err := time.ParseDuration(s)
	return err == nil && d >= 0
}

// checkQuotaValue refuses a limit that cannot be given for the dimension name.
func (r *Registry) checkQuotaValue(name string, limit int64) error {
	d, registered, err := r.Limitable(name)
	switch {
	case err != nil:
		return err
	case registered && d.Kind != DimensionQuota:
		return planValueError(name, "it is a "+string(d.Kind)+" and has no limit")
	case limit < unlimited:
		return planValueError(name, "the limit is below -1")
	}
	return nil
}

// checkEntitlementValue refuses a value that cannot be granted for the
// dimension name.
func (r *Registry) checkEntitlementValue(name string, value EntitlementValue) error {
	d, registered, err := r.Limitable(name)
	if err != nil || !registered {
		return err
	}
	reason := ""
	switch {
	case d.Kind == DimensionQuota:
		reason = "it is a quota and grants nothing"
	case d.Kind == DimensionSwitch && len(value.Names) > 0:
		reason = "a switch grants no names"
	case d.Kind == DimensionSet && value.Granted:
		reason = "a set grants names only"
	default:
		return nil
	}
	return planValueError(name, reason)
}

// planValueError refuses a plan's value for the dimension name.
func planValueError(name, reason string) error {
	owner, _, layered := splitDimensionName(name)
	if !layered {
		owner = ""
	}
	return &DimensionNameError{Owner: owner, Name: name, Reason: reason}
}

// planError is one reason a catalogue is refused.
type planError struct {
	// position is the plan's place in the catalogue, from 1.
	position int
	id       string
	err      error
}

// Error names the plan and the reason.
func (e *planError) Error() string {
	return "quota: plan " + strconv.Itoa(e.position) + " (" + strconv.Quote(e.id) + "): " + e.err.Error()
}

// Unwrap returns the reason.
func (e *planError) Unwrap() error { return e.err }

// UnknownPlanError is returned for the id of a plan that the catalogue does
// not hold.
type UnknownPlanError struct {
	ID string
}

// Error returns a human-readable description of the unknown plan.
func (e *UnknownPlanError) Error() string {
	return "quota: unknown plan: " + strconv.Quote(e.ID)
}

// Grant is what a tenant has from its plan.
type Grant struct {
	// Plan is the plan's id.
	Plan string
	// Quotas are the plan's own limits: an absent one is the deployment's
	// default.
	Quotas *Quotas
	// Entitlements are everything the tenant is granted. Nil is the
	// deployment's default.
	Entitlements *Entitlements
}

// Catalogue is the plans a deployment offers.
type Catalogue []Plan

// Validate accepts the catalogue whole, or returns every error in it, joined.
// A value of a dimension is checked against registry: a name nobody registered
// is an *UnknownDimensionError, unless the registry keeps it, a DimensionUsage
// an *UnlimitedDimensionError, and a value of another kind than the
// dimension's a *DimensionNameError.
func (c Catalogue) Validate(registry *Registry) error {
	var refused []error
	ids, names := make(map[string]bool, len(c)), make(map[string]bool, len(c))
	for i := range c {
		p := &c[i]
		reasons := p.check(registry)
		if p.ID != "" && ids[p.ID] {
			reasons = append(reasons, errPlanRepeatedID)
		}
		if p.Name != "" && names[p.Name] {
			reasons = append(reasons, errPlanRepeatedName)
		}
		ids[p.ID], names[p.Name] = true, true
		for _, reason := range reasons {
			refused = append(refused, &planError{position: i + 1, id: p.ID, err: reason})
		}
	}
	return errors.Join(refused...)
}

// Resolve returns what the plan id grants a tenant, or *UnknownPlanError.
//
// The quotas hold the plan's own limits: one it leaves out stays absent, which
// is the deployment's default wherever a limit is read (ResolveQuotas). A
// tenant's entitlements count whole, so those are complete: one the plan
// leaves out has its value in defaults, the deployment's, and a layer's that
// defaults leaves out the one it is registered with. Nil defaults are
// DefaultEntitlements.
func (c Catalogue) Resolve(registry *Registry, id string, defaults *Entitlements) (*Quotas, *Entitlements, error) {
	i := slices.IndexFunc(c, func(p Plan) bool { return p.ID == id })
	if i < 0 {
		return nil, nil, &UnknownPlanError{ID: id}
	}
	p := &c[i]
	if refused := p.check(registry); len(refused) > 0 {
		return nil, nil, &planError{position: i + 1, id: id, err: errors.Join(refused...)}
	}
	return p.quotas(), p.entitlements(registry, defaults), nil
}

// quotas returns the limits the plan gives.
func (p *Plan) quotas() *Quotas {
	out := &Quotas{}
	for name, limit := range p.Quotas {
		if field, own := limitFields[name]; own {
			*field(out) = &limit
			continue
		}
		if out.Layers == nil {
			out.Layers = make(map[string]int64)
		}
		out.Layers[name] = limit
	}
	return out
}

// entitlements returns everything a tenant on the plan is granted.
func (p *Plan) entitlements(registry *Registry, defaults *Entitlements) *Entitlements {
	if defaults == nil {
		defaults = DefaultEntitlements()
	}
	out := *defaults
	for _, field := range entitlementSets {
		*field(&out) = slices.Clone(*field(&out))
	}
	layers := registry.layerEntitlements()
	maps.Copy(layers, defaults.Layers)
	for name, value := range p.Entitlements {
		if field, own := entitlementSwitches[name]; own {
			*field(&out) = value.Granted
		} else if field, own := entitlementSets[name]; own {
			*field(&out) = slices.Clone(value.Names)
		} else {
			layers[name] = value
		}
	}
	out.Layers = nil
	if len(layers) > 0 {
		for name, value := range layers {
			value.Names = slices.Clone(value.Names)
			layers[name] = value
		}
		out.Layers = layers
	}
	return &out
}

// layerEntitlements returns what the switches and sets of the layers above
// go-qrdb grant by default, where that is anything.
func (r *Registry) layerEntitlements() map[string]EntitlementValue {
	r.declareBuiltins()
	r.mu.RLock()
	defer r.mu.RUnlock()
	granted := make(map[string]EntitlementValue)
	for name, d := range r.dimensions {
		if d.owner != "" && !d.DefaultEntitlement.isZero() {
			granted[name] = d.DefaultEntitlement
		}
	}
	return granted
}

// entitlementSwitches maps the name of each switch of go-qrdb to the field
// that holds it.
var entitlementSwitches = map[string]func(*Entitlements) *bool{
	FeatureDedicatedRaft:        func(e *Entitlements) *bool { return &e.AllowDedicatedRaft },
	FeatureVolumeStorage:        func(e *Entitlements) *bool { return &e.AllowVolumeStorage },
	FeatureSystemManagedBarrier: func(e *Entitlements) *bool { return &e.AllowSystemManagedBarrier },
	FeatureDedicatedWAL:         func(e *Entitlements) *bool { return &e.AllowDedicatedWAL },
	dimensionSQLiteVFS:          func(e *Entitlements) *bool { return &e.AllowSQLiteVFS },
	dimensionReplicatedAudit:    func(e *Entitlements) *bool { return &e.AllowReplicatedAudit },
}

// entitlementSets maps the name of each set of go-qrdb to the field that
// holds its names.
var entitlementSets = map[string]func(*Entitlements) *[]string{
	dimensionIsolationModes: func(e *Entitlements) *[]string { return &e.AllowedIsolationModes },
	dimensionBarrierModes:   func(e *Entitlements) *[]string { return &e.AllowedBarrierModes },
	dimensionVolumePools:    func(e *Entitlements) *[]string { return &e.AllowedVolumePools },
}
