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
	"math"
	"reflect"
	"strings"
	"testing"
)

// planRegistry returns a registry with one dimension of each kind of a layer
// above go-qrdb.
func planRegistry(t *testing.T) *Registry {
	t.Helper()
	r := NewRegistry(false)
	err := r.Register("quicbaas",
		Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota, Default: 5, PerItem: true},
		Dimension{Name: "quicbaas.hours", Unit: "hours", Kind: DimensionUsage},
		Dimension{Name: "quicbaas.backups", Kind: DimensionSwitch, DefaultEntitlement: EntitlementValue{Granted: true}},
		Dimension{Name: "quicbaas.export", Kind: DimensionSwitch},
		Dimension{Name: "quicbaas.sizes", Kind: DimensionSet, DefaultEntitlement: EntitlementValue{Names: []string{"s1"}}},
	)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	return r
}

// paid returns a plan that is not free, with the grace time given.
func paid(graceTime string) Plan {
	free := false
	return Plan{ID: "pro", Name: "Pro", Free: &free, GraceTime: graceTime}
}

func TestCatalogue_FreeIsTrueWhenNotGiven(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		free *bool
		want bool
	}{{nil, true}, {&yes, true}, {&no, false}} {
		p := Plan{ID: "p", Name: "P", Free: tc.free}
		if got := p.isFree(); got != tc.want {
			t.Errorf("isFree() with free %v = %v, want %v", tc.free, got, tc.want)
		}
		err := Catalogue{p}.Validate(planRegistry(t))
		if got := err == nil; got != tc.want {
			t.Errorf("Validate without a grace_time, want accepted %v: %v", tc.want, err)
		}
	}
}

func TestCatalogue_PaidPlanNeedsAGraceTime(t *testing.T) {
	r := planRegistry(t)
	if err := (Catalogue{paid("")}).Validate(r); !errors.Is(err, errPlanWithoutGrace) {
		t.Errorf("Validate = %v, want %v", err, errPlanWithoutGrace)
	}
	for _, graceTime := range []string{"-1h", "a week"} {
		if err := (Catalogue{paid(graceTime)}).Validate(r); !errors.Is(err, errPlanGraceTime) {
			t.Errorf("Validate with grace_time %q = %v, want %v", graceTime, err, errPlanGraceTime)
		}
	}
	// No time at all is an answer as well, when it is given.
	for _, graceTime := range []string{"0s", "168h"} {
		if err := (Catalogue{paid(graceTime)}).Validate(r); err != nil {
			t.Errorf("Validate with grace_time %q: %v", graceTime, err)
		}
	}
}

func TestCatalogue_FreePlanNeedsNone(t *testing.T) {
	free := true
	c := Catalogue{
		{ID: "a", Name: "A"},
		{ID: "b", Name: "B", Free: &free},
		{ID: "c", Name: "C", GraceTime: "24h", KeepingTime: "720h"},
	}
	if err := c.Validate(planRegistry(t)); err != nil {
		t.Errorf("Validate: %v", err)
	}
}

func TestCatalogue_RepeatedIDOrNameRefused(t *testing.T) {
	first := Plan{ID: "a", Name: "A"}
	for _, tc := range []struct {
		second Plan
		want   error
		not    error
	}{
		{Plan{ID: "a", Name: "B"}, errPlanRepeatedID, errPlanRepeatedName},
		{Plan{ID: "b", Name: "A"}, errPlanRepeatedName, errPlanRepeatedID},
	} {
		err := Catalogue{first, tc.second}.Validate(planRegistry(t))
		if !errors.Is(err, tc.want) || errors.Is(err, tc.not) {
			t.Errorf("Validate with %+v = %v, want only %v", tc.second, err, tc.want)
		}
	}
}

func TestCatalogue_ReservedIDRefused(t *testing.T) {
	r := planRegistry(t)
	if err := (Catalogue{{ID: "custom", Name: "Custom"}}).Validate(r); !errors.Is(err, errPlanReservedID) {
		t.Errorf("Validate = %v, want %v", err, errPlanReservedID)
	}
	if err := (Catalogue{{ID: "a", Name: "custom"}}).Validate(r); err != nil {
		t.Errorf("Validate with the name custom: %v", err)
	}
}

func TestCatalogue_EveryErrorReported(t *testing.T) {
	bad := paid("")
	bad.KeepingTime = "-1h"
	bad.Metadata = map[string]any{"rank": math.NaN()}
	bad.Quotas = map[string]int64{
		"databases":        -2,
		"nobodys":          1,
		"quicbaas.nothing": 1,
		"quicbaas.hours":   1,
		"quicbaas.backups": 1,
	}
	bad.Entitlements = map[string]EntitlementValue{
		"quicbaas.units":   {Granted: true},
		"quicbaas.export":  {Names: []string{"a"}},
		"quicbaas.sizes":   {Granted: true},
		"quicbaas.unknown": {Granted: true},
	}
	c := Catalogue{{ID: "ok", Name: "OK"}, bad, {ID: "pro", Name: "Pro"}, {ID: "custom"}, {}}
	err := c.Validate(planRegistry(t))
	if err == nil {
		t.Fatal("Validate accepted the catalogue")
	}
	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		t.Fatalf("Validate returned a %T, want joined errors", err)
	}
	// 12 of the second plan, its id and its name again, 2 of the fourth and 2
	// of the last.
	if got := len(joined.Unwrap()); got != 18 {
		t.Errorf("Validate reported %d errors, want 18:\n%v", got, err)
	}
	for _, want := range []error{
		errPlanWithoutID, errPlanReservedID, errPlanRepeatedID, errPlanWithoutName, errPlanRepeatedName,
		errPlanWithoutGrace, errPlanKeepingTime, errPlanMetadataValue,
	} {
		if !errors.Is(err, want) {
			t.Errorf("Validate does not report %q:\n%v", want, err)
		}
	}
	for _, want := range []string{
		`plan 2 ("pro")`, `plan 3 ("pro")`, `plan 4 ("custom")`, `plan 5 ("")`,
		`"databases"`, `"nobodys"`, `"quicbaas.nothing"`, `"quicbaas.hours"`, `"quicbaas.backups"`,
		`"quicbaas.units"`, `"quicbaas.export"`, `"quicbaas.sizes"`, `"quicbaas.unknown"`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Validate does not name %s:\n%v", want, err)
		}
	}
	wantAs[*UnknownDimensionError](t, err)
	wantAs[*UnlimitedDimensionError](t, err)
	wantAs[*DimensionNameError](t, err)
}

// wantAs fails unless err holds an E.
func wantAs[E error](t *testing.T, err error) {
	t.Helper()
	var want E
	if !errors.As(err, &want) {
		t.Errorf("no %T in:\n%v", want, err)
	}
}

func TestCatalogue_UnregisteredLayerNameFollowsTheRegistry(t *testing.T) {
	c := Catalogue{{
		ID: "a", Name: "A",
		Quotas:       map[string]int64{"other.units": 1},
		Entitlements: map[string]EntitlementValue{"other.sizes": {Names: []string{"s"}}},
	}}
	if err := c.Validate(NewRegistry(true)); err != nil {
		t.Errorf("Validate with a registry that keeps unknown names: %v", err)
	}
	wantAs[*UnknownDimensionError](t, c.Validate(NewRegistry(false)))
}

func TestResolve_UnknownPlanRefused(t *testing.T) {
	c := Catalogue{{ID: "a", Name: "A"}}
	for _, id := range []string{"", "A", "b", "custom"} {
		quotas, entitlements, err := c.Resolve(planRegistry(t), id, nil)
		var unknown *UnknownPlanError
		if !errors.As(err, &unknown) || unknown.ID != id || !strings.Contains(err.Error(), `"`+id+`"`) {
			t.Errorf("Resolve(%q) = %v, want an *UnknownPlanError with the id", id, err)
		}
		if quotas != nil || entitlements != nil {
			t.Errorf("Resolve(%q) = %v, %v, want nothing", id, quotas, entitlements)
		}
	}
}

func TestResolve_RefusedPlanGrantsNothing(t *testing.T) {
	c := Catalogue{{ID: "a", Name: "A", Quotas: map[string]int64{"quicbaas.nothing": 1}}}
	quotas, entitlements, err := c.Resolve(planRegistry(t), "a", nil)
	wantAs[*UnknownDimensionError](t, err)
	if quotas != nil || entitlements != nil {
		t.Errorf("Resolve = %v, %v, want nothing", quotas, entitlements)
	}
}

func TestResolve_LimitLeftOutIsTheDefault(t *testing.T) {
	r := planRegistry(t)
	limits := map[string]int64{"quicbaas.units": 9}
	n := int64(0)
	for name := range limitFields {
		limits[name] = n // from none upwards, so a mixed-up field shows
		n++
	}
	c := Catalogue{{ID: "none", Name: "None"}, {ID: "all", Name: "All", Quotas: limits}}

	quotas, _, err := c.Resolve(r, "none", nil)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !reflect.DeepEqual(quotas, &Quotas{}) {
		t.Errorf("quotas of a plan that gives none = %+v, want every limit absent", quotas)
	}

	quotas, _, err = c.Resolve(r, "all", nil)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for name, field := range limitFields {
		if got := *field(quotas); got == nil || *got != limits[name] {
			t.Errorf("limit %s = %v, want %d", name, got, limits[name])
		}
	}
	if want := map[string]int64{"quicbaas.units": 9}; !reflect.DeepEqual(quotas.Layers, want) {
		t.Errorf("Layers = %v, want %v", quotas.Layers, want)
	}
}

func TestResolve_EntitlementLeftOutIsTheDefault(t *testing.T) {
	r := planRegistry(t)
	c := Catalogue{{ID: "a", Name: "A", Entitlements: map[string]EntitlementValue{
		"dedicated_raft": {Granted: true},
		"dedicated_wal":  {},
		"volume_pools":   {Names: []string{"fast"}},
		"barrier_modes":  {},
		"quicbaas.sizes": {Names: []string{"s1", "s2"}},
	}}}
	defaults := &Entitlements{
		AllowedIsolationModes: []string{"prefix", "raft"},
		AllowDedicatedWAL:     true,
		AllowSQLiteVFS:        true,
		AllowedBarrierModes:   []string{"software"},
		Layers:                map[string]EntitlementValue{"quicbaas.export": {Granted: true}},
	}
	_, got, err := c.Resolve(r, "a", defaults)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	want := &Entitlements{
		AllowedIsolationModes: []string{"prefix", "raft"},
		AllowDedicatedRaft:    true,
		AllowSQLiteVFS:        true,
		AllowedVolumePools:    []string{"fast"},
		Layers: map[string]EntitlementValue{
			"quicbaas.backups": {Granted: true}, // as it is registered
			"quicbaas.export":  {Granted: true}, // as the deployment gives it
			"quicbaas.sizes":   {Names: []string{"s1", "s2"}},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("entitlements = %+v, want %+v", got, want)
	}

	// The result is the caller's own.
	got.AllowedIsolationModes[0], got.AllowedVolumePools[0] = "x", "x"
	got.Layers["quicbaas.sizes"].Names[0] = "x"
	if defaults.AllowedIsolationModes[0] != "prefix" || len(defaults.Layers) != 1 ||
		c[0].Entitlements["volume_pools"].Names[0] != "fast" || c[0].Entitlements["quicbaas.sizes"].Names[0] != "s1" {
		t.Error("a change of the result changed the catalogue or the defaults")
	}

	_, got, err = Catalogue{{ID: "b", Name: "B"}}.Resolve(NewRegistry(false), "b", nil)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if want := DefaultEntitlements(); !reflect.DeepEqual(got, want) {
		t.Errorf("entitlements without defaults = %+v, want %+v", got, want)
	}
}

// TestPlan_EveryOwnDimensionHasItsField holds the three tables of fields
// against the dimensions go-qrdb declares.
func TestPlan_EveryOwnDimensionHasItsField(t *testing.T) {
	for _, d := range builtinDimensions() {
		var ok bool
		switch d.Kind {
		case DimensionQuota:
			_, ok = limitFields[d.Name]
		case DimensionSwitch:
			_, ok = entitlementSwitches[d.Name]
		case DimensionSet:
			_, ok = entitlementSets[d.Name]
		case DimensionUsage:
			ok = true
		}
		if !ok {
			t.Errorf("the %s %s has no field", d.Kind, d.Name)
		}
	}
}

func TestPlan_JSONFieldNames(t *testing.T) {
	const doc = `{"id":"pro","name":"Pro","description":"d","free":false,"metadata":{"bullets":["a"]},` +
		`"quotas":{"databases":3},"entitlements":{"dedicated_raft":{"granted":true}},` +
		`"grace_time":"168h","keeping_time":"720h"}`
	var p Plan
	if err := json.Unmarshal([]byte(doc), &p); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	got, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(got) != doc {
		t.Errorf("plan = %s, want %s", got, doc)
	}
}
