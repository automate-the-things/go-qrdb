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
	"errors"
	"maps"
	"slices"
)

// errChoiceValues refuses a Choice that names a plan of the catalogue and
// gives values beside it.
var errChoiceValues = errors.New("a plan of the catalogue takes no values of the tenant's own")

// Bounds are what a tenant may ask for when it defines a plan of its own, a
// custom plan: the highest value per dimension, and the terms of such a plan.
type Bounds struct {
	// Free is false where a custom plan is paid. Bounds that do not give it
	// make it free.
	Free *bool `json:"free,omitempty" yaml:"free,omitempty" scope:"cluster" apply:"restart"`
	// GraceTime and KeepingTime are those of every custom plan, as a Plan has
	// them: a paid one has a GraceTime.
	GraceTime   string `json:"grace_time,omitempty" yaml:"grace_time,omitempty" scope:"cluster" apply:"restart"`
	KeepingTime string `json:"keeping_time,omitempty" yaml:"keeping_time,omitempty" scope:"cluster" apply:"restart"`
	// Quotas and Entitlements hold the highest values, by the name of the
	// dimension, of any layer: -1 bounds nothing, a switch may be asked for
	// where it is granted, and a set may name what is named here. A dimension
	// left out is bounded by the deployment's default.
	Quotas       map[string]int64            `json:"quotas,omitempty" yaml:"quotas,omitempty" scope:"cluster" apply:"restart"`
	Entitlements map[string]EntitlementValue `json:"entitlements,omitempty" yaml:"entitlements,omitempty" scope:"cluster" apply:"restart"`
}

// plan returns the plan that grants the highest values. Its id and its name
// are never read.
func (b *Bounds) plan() *Plan {
	return &Plan{
		ID: "bounds", Name: "bounds", Free: b.Free, GraceTime: b.GraceTime, KeepingTime: b.KeepingTime,
		Quotas: b.Quotas, Entitlements: b.Entitlements,
	}
}

// Choice is the plan a tenant asks for.
type Choice struct {
	// Plan is the id of a plan of the catalogue, or "custom" for a plan the
	// tenant defines itself.
	Plan string
	// Quotas and Entitlements are the values of a custom plan, by the name of
	// the dimension, of any layer. A dimension left out has the deployment's
	// default.
	Quotas       map[string]int64
	Entitlements map[string]EntitlementValue
}

// plan returns the custom plan the choice defines. Its id and its name are
// never read.
func (c *Choice) plan() *Plan {
	return &Plan{ID: "choice", Name: "choice", Quotas: c.Quotas, Entitlements: c.Entitlements}
}

// choiceError is why a choice has no answer.
type choiceError struct {
	// subject is what is wrong: the bounds or the custom plan.
	subject string
	err     error
}

// Error names the subject and the reason.
func (e *choiceError) Error() string { return "quota: " + e.subject + ": " + e.err.Error() }

// Unwrap returns the reason.
func (e *choiceError) Unwrap() error { return e.err }

// ResolveChoice answers a tenant's choice of a plan: what it grants, whether
// it is free, and the names of the dimensions above the bounds, in order. An
// administrator approves a choice that is not free or that has a dimension
// above the bounds; every other one needs no approval.
//
// The quotas and entitlements are those Catalogue.Resolve gives: a quota left
// out stays absent, and the entitlements are complete. defaultQuotas and
// defaultEntitlements are the deployment's defaults. A nil one, or a limit it
// leaves out, is the default a dimension is registered with.
//
// A plan of the catalogue is never above the bounds. A custom plan is compared
// with them by everything it grants, so a dimension it leaves out counts with
// its default. Nil bounds are not set: then no custom plan is free, and every
// dimension it gives a value for is above them.
//
// It returns *UnknownPlanError for a plan the catalogue does not hold, and
// every error in the bounds or in the values of a custom plan, joined, as
// Catalogue.Validate does.
func ResolveChoice(
	registry *Registry, catalogue Catalogue, bounds *Bounds,
	defaultQuotas *Quotas, defaultEntitlements *Entitlements, choice Choice,
) (quotas *Quotas, entitlements *Entitlements, free bool, above []string, err error) {
	if choice.Plan != reservedPlanID {
		quotas, entitlements, err = catalogue.Resolve(registry, choice.Plan, defaultEntitlements)
		if err != nil {
			return nil, nil, false, nil, err
		}
		if len(choice.Quotas)+len(choice.Entitlements) > 0 {
			return nil, nil, false, nil, &choiceError{subject: "the choice", err: errChoiceValues}
		}
		i := slices.IndexFunc(catalogue, func(p Plan) bool { return p.ID == choice.Plan })
		return quotas, entitlements, catalogue[i].isFree(), nil, nil
	}

	if bounds != nil {
		if refused := bounds.plan().check(registry); len(refused) > 0 {
			return nil, nil, false, nil, &choiceError{subject: "the plan bounds", err: errors.Join(refused...)}
		}
	}
	custom := choice.plan()
	if refused := custom.check(registry); len(refused) > 0 {
		return nil, nil, false, nil, &choiceError{subject: "the custom plan", err: errors.Join(refused...)}
	}
	quotas, entitlements = custom.quotas(), custom.entitlements(registry, defaultEntitlements)
	if bounds == nil {
		above = slices.AppendSeq(slices.Collect(maps.Keys(choice.Quotas)), maps.Keys(choice.Entitlements))
		slices.Sort(above)
		return quotas, entitlements, false, slices.Compact(above), nil
	}

	highest := bounds.plan()
	above = append(
		registry.quotasAbove(ResolveQuotas(quotas, defaultQuotas), ResolveQuotas(highest.quotas(), defaultQuotas)),
		entitlementsAbove(entitlements, highest.entitlements(registry, defaultEntitlements))...,
	)
	slices.Sort(above)
	return quotas, entitlements, highest.isFree(), slices.Compact(above), nil
}

// quotasAbove returns the names of the limits of asked that are above those of
// highest. Both are resolved (ResolveQuotas).
func (r *Registry) quotasAbove(asked, highest *Quotas) []string {
	var above []string
	for name, field := range limitFields {
		if limitAbove(**field(asked), **field(highest)) {
			above = append(above, name)
		}
	}
	layers := maps.Clone(highest.Layers)
	if layers == nil {
		layers = make(map[string]int64, len(asked.Layers))
	}
	maps.Copy(layers, asked.Layers)
	for name := range layers {
		if limitAbove(r.layerLimit(asked, name), r.layerLimit(highest, name)) {
			above = append(above, name)
		}
	}
	return above
}

// layerLimit returns the limit q has for a layer's dimension: its value, else
// the default the dimension is registered with. A name nobody registered has
// none to fall back on and is 0, so nothing is asked for under it unnoticed.
func (r *Registry) layerLimit(q *Quotas, name string) int64 {
	if limit, ok := q.Layers[name]; ok {
		return limit
	}
	d, _ := r.Lookup(name)
	return d.Default
}

// limitAbove reports whether a limit lies above the highest one: unlimited is
// above every number.
func limitAbove(limit, highest int64) bool {
	if highest == unlimited {
		return false
	}
	return limit == unlimited || limit > highest
}

// entitlementsAbove returns the names of the entitlements of asked that grant
// what highest does not. Both are complete (Plan.entitlements).
func entitlementsAbove(asked, highest *Entitlements) []string {
	var above []string
	for name, field := range entitlementSwitches {
		if *field(asked) && !*field(highest) {
			above = append(above, name)
		}
	}
	for name, field := range entitlementSets {
		names, allowed := *field(asked), *field(highest)
		if name == dimensionBarrierModes {
			names, allowed = barrierModes(names), barrierModes(allowed)
		}
		if namesAbove(names, allowed) {
			above = append(above, name)
		}
	}
	for name, value := range asked.Layers {
		allowed := highest.Layers[name]
		if value.Granted && !allowed.Granted || namesAbove(value.Names, allowed.Names) {
			above = append(above, name)
		}
	}
	return above
}

// barrierModes returns the strategies a list of barrier modes allows: an empty
// one allows the software strategies.
func barrierModes(names []string) []string {
	if len(names) == 0 {
		return slices.Collect(maps.Keys(defaultBarrierModes))
	}
	return names
}

// namesAbove reports whether names holds one that allowed does not.
func namesAbove(names, allowed []string) bool {
	return slices.ContainsFunc(names, func(name string) bool { return !slices.Contains(allowed, name) })
}
