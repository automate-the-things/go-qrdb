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
	"reflect"
	"strings"
	"testing"
)

// limits and grants are the two maps of a plan, the bounds and a choice.
type (
	limits = map[string]int64
	grants = map[string]EntitlementValue
)

// names is the value of a set.
func names(names ...string) EntitlementValue { return EntitlementValue{Names: names} }

// granted is the value of a switch that is on.
var granted = EntitlementValue{Granted: true}

// wantAbove resolves a custom plan against the bounds and the registered
// defaults, and fails unless exactly the dimensions want are above them.
func wantAbove(t *testing.T, bounds *Bounds, quotas limits, entitlements grants, want ...string) {
	t.Helper()
	choice := Choice{Plan: "custom", Quotas: quotas, Entitlements: entitlements}
	_, _, _, above, err := ResolveChoice(planRegistry(t), nil, bounds, nil, nil, choice)
	if err != nil {
		t.Errorf("ResolveChoice(%+v) with the bounds %+v: %v", choice, bounds, err)
		return
	}
	if len(above)+len(want) > 0 && !reflect.DeepEqual(above, want) {
		t.Errorf("ResolveChoice(%+v) with the bounds %+v: above = %q, want %q", choice, bounds, above, want)
	}
}

func TestResolveChoice_CataloguePlanIsNeverAboveTheBounds(t *testing.T) {
	r := planRegistry(t)
	team := paid("168h")
	team.Quotas = limits{"databases": -1, "quicbaas.units": 1000}
	team.Entitlements = grants{"dedicated_raft": granted}
	catalogue := Catalogue{{ID: "free", Name: "Free", Quotas: limits{"databases": 50}}, team}
	defaults := &Entitlements{AllowedIsolationModes: []string{"prefix", "raft"}}

	for _, bounds := range []*Bounds{nil, {Quotas: limits{"databases": 0}}} {
		for id, wantFree := range map[string]bool{"free": true, "pro": false} {
			quotas, entitlements, free, above, err := ResolveChoice(r, catalogue, bounds, nil, defaults, Choice{Plan: id})
			if err != nil {
				t.Fatalf("ResolveChoice(%s): %v", id, err)
			}
			if free != wantFree || len(above) != 0 {
				t.Errorf("ResolveChoice(%s): free = %v, above = %q; want %v and none", id, free, above, wantFree)
			}
			wantQuotas, wantEntitlements, err := catalogue.Resolve(r, id, defaults)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(quotas, wantQuotas) || !reflect.DeepEqual(entitlements, wantEntitlements) {
				t.Errorf("ResolveChoice(%s) grants %+v, %+v; want what the plan grants, %+v, %+v",
					id, quotas, entitlements, wantQuotas, wantEntitlements)
			}
		}
	}
}

func TestResolveChoice_InsideTheBounds(t *testing.T) {
	r := planRegistry(t)
	yes, no := true, false
	choice := Choice{
		Plan:         "custom",
		Quotas:       limits{"databases": 10, "users": 3, "quicbaas.units": 0},
		Entitlements: grants{"dedicated_raft": granted, "quicbaas.sizes": names("s2")},
	}
	for _, tc := range []struct{ free, want *bool }{{nil, &yes}, {&yes, &yes}, {&no, &no}} {
		bounds := &Bounds{
			Free: tc.free, GraceTime: "168h",
			Quotas:       limits{"databases": 10},
			Entitlements: grants{"dedicated_raft": granted, "quicbaas.sizes": names("s1", "s2")},
		}
		quotas, entitlements, free, above, err := ResolveChoice(r, nil, bounds, nil, nil, choice)
		if err != nil {
			t.Fatalf("ResolveChoice: %v", err)
		}
		if free != *tc.want || len(above) != 0 {
			t.Errorf("free = %v, above = %q; want %v and none", free, above, *tc.want)
		}
		ten, three := int64(10), int64(3)
		wantQuotas := &Quotas{MaxDatabases: &ten, MaxUsers: &three, Layers: limits{"quicbaas.units": 0}}
		if !reflect.DeepEqual(quotas, wantQuotas) {
			t.Errorf("quotas = %+v, want %+v", quotas, wantQuotas)
		}
		wantEntitlements := &Entitlements{
			AllowedIsolationModes: []string{"prefix"},
			AllowDedicatedRaft:    true,
			Layers:                grants{"quicbaas.backups": granted, "quicbaas.sizes": names("s2")},
		}
		if !reflect.DeepEqual(entitlements, wantEntitlements) {
			t.Errorf("entitlements = %+v, want %+v", entitlements, wantEntitlements)
		}
	}
}

func TestResolveChoice_NamesEveryDimensionAbove(t *testing.T) {
	bounds := &Bounds{
		Quotas:       limits{"databases": 10, "users": 10, "storage_bytes": 10, "quicbaas.units": 10},
		Entitlements: grants{"volume_pools": names("fast"), "dedicated_wal": granted},
	}
	wantAbove(t, bounds,
		limits{"users": 11, "databases": 10, "storage_bytes": 11, "quicbaas.units": 11},
		grants{
			"volume_pools": names("fast", "slow"), "dedicated_wal": granted,
			"dedicated_raft": granted, "quicbaas.export": granted,
		},
		"dedicated_raft", "quicbaas.export", "quicbaas.units", "storage_bytes", "users", "volume_pools")
}

func TestResolveChoice_NoBoundsHoldsEveryCustomPlan(t *testing.T) {
	r := planRegistry(t)
	for _, tc := range []struct {
		choice Choice
		want   []string
	}{
		{Choice{Plan: "custom"}, nil},
		{
			Choice{
				Plan: "custom", Quotas: limits{"users": 0, "databases": 1},
				Entitlements: grants{"dedicated_raft": {}},
			},
			[]string{"databases", "dedicated_raft", "users"},
		},
	} {
		quotas, entitlements, free, above, err := ResolveChoice(r, nil, nil, nil, nil, tc.choice)
		if err != nil || quotas == nil || entitlements == nil {
			t.Fatalf("ResolveChoice(%+v) = %v, %v, %v; want what it grants", tc.choice, quotas, entitlements, err)
		}
		if free || len(above) != len(tc.want) || len(above) > 0 && !reflect.DeepEqual(above, tc.want) {
			t.Errorf("ResolveChoice(%+v): free = %v, above = %q; want not free and %q", tc.choice, free, above, tc.want)
		}
	}
}

func TestResolveChoice_LeftOutOfTheBoundsIsTheDefault(t *testing.T) {
	// The defaults the dimensions are registered with: 5 databases, unlimited
	// users, prefix isolation and the software strategies of a barrier.
	bounds := &Bounds{}
	wantAbove(t, bounds, nil, nil)
	wantAbove(t, bounds, limits{"databases": 5, "users": -1}, grants{"isolation_modes": names("prefix")})
	wantAbove(t, bounds, limits{"databases": 6}, grants{"isolation_modes": names("raft"), "dedicated_raft": granted},
		"databases", "dedicated_raft", "isolation_modes")
	wantAbove(t, bounds, nil, grants{"barrier_modes": names("none", "shamir")})
	wantAbove(t, bounds, nil, grants{"barrier_modes": names("shamir", "tpm2")}, "barrier_modes")

	// The deployment's own defaults come before those.
	two, hundred := int64(2), int64(100)
	quotas := &Quotas{MaxDatabases: &two, MaxStorageBytes: &hundred, Layers: limits{"quicbaas.units": 7}}
	entitlements := &Entitlements{AllowDedicatedRaft: true, Layers: grants{"quicbaas.export": granted}}
	choice := Choice{
		Plan:         "custom",
		Quotas:       limits{"databases": 3, "storage_bytes": 100, "quicbaas.units": 7},
		Entitlements: grants{"dedicated_raft": granted, "quicbaas.export": granted, "isolation_modes": names("prefix")},
	}
	_, _, _, above, err := ResolveChoice(planRegistry(t), nil, bounds, quotas, entitlements, choice)
	if want := []string{"databases", "isolation_modes"}; err != nil || !reflect.DeepEqual(above, want) {
		t.Errorf("above = %q, %v; want %q", above, err, want)
	}
}

// A choice that leaves a dimension out is granted its default, so a default
// above the bounds is above them whether the choice names it or not.
func TestResolveChoice_DefaultAboveTheBoundsIsAbove(t *testing.T) {
	bounds := &Bounds{
		Quotas: limits{"databases": 4, "quicbaas.units": 4},
		Entitlements: grants{
			"isolation_modes": names("raft"), "barrier_modes": names("tpm2"),
			"quicbaas.backups": {}, "quicbaas.sizes": {},
		},
	}
	wantAbove(t, bounds, nil, nil,
		"barrier_modes", "databases", "isolation_modes", "quicbaas.backups", "quicbaas.sizes", "quicbaas.units")
	wantAbove(t, bounds,
		limits{"databases": 4, "quicbaas.units": 0},
		grants{
			"isolation_modes": {}, "barrier_modes": names("tpm2"),
			"quicbaas.backups": {}, "quicbaas.sizes": {},
		})
}

func TestResolveChoice_UnlimitedIsAboveEveryNumber(t *testing.T) {
	const most = 1<<63 - 1
	for _, name := range []string{"databases", "quicbaas.units"} {
		wantAbove(t, &Bounds{Quotas: limits{name: most}}, limits{name: -1}, nil, name)
		wantAbove(t, &Bounds{Quotas: limits{name: 0}}, limits{name: -1}, nil, name)
		wantAbove(t, &Bounds{Quotas: limits{name: -1}}, limits{name: -1}, nil)
		wantAbove(t, &Bounds{Quotas: limits{name: -1}}, limits{name: most}, nil)
	}
}

func TestResolveChoice_SetNamesOnlyWhatTheBoundsName(t *testing.T) {
	for _, name := range []string{"volume_pools", "quicbaas.sizes"} {
		bounds := &Bounds{Entitlements: grants{name: names("s1", "s2")}}
		wantAbove(t, bounds, nil, grants{name: names("s2", "s1")})
		wantAbove(t, bounds, nil, grants{name: names("s2")})
		wantAbove(t, bounds, nil, grants{name: {}})
		wantAbove(t, bounds, nil, grants{name: names("s1", "s3")}, name)
	}
	// No name of a barrier mode means the software strategies.
	bounds := &Bounds{Entitlements: grants{"barrier_modes": names("tpm2")}}
	wantAbove(t, bounds, nil, grants{"barrier_modes": {}}, "barrier_modes")
}

func TestResolveChoice_ALayersDimensionIsBoundedToo(t *testing.T) {
	bounds := &Bounds{Quotas: limits{"quicbaas.units": 8}, Entitlements: grants{"quicbaas.export": granted}}
	wantAbove(t, bounds, limits{"quicbaas.units": 8}, grants{"quicbaas.export": granted})
	wantAbove(t, bounds, limits{"quicbaas.units": 9}, nil, "quicbaas.units")
	// Left out of the bounds, it is bounded by what it is registered with.
	wantAbove(t, &Bounds{}, limits{"quicbaas.units": 5}, grants{"quicbaas.backups": granted})
	wantAbove(t, &Bounds{}, limits{"quicbaas.units": 6}, grants{"quicbaas.export": granted},
		"quicbaas.export", "quicbaas.units")

	// A name nobody registered has no default: only the bounds allow it.
	choice := Choice{Plan: "custom", Quotas: limits{"other.units": 1}, Entitlements: grants{"other.sizes": names("s")}}
	for _, tc := range []struct {
		bounds *Bounds
		want   []string
	}{
		{&Bounds{}, []string{"other.sizes", "other.units"}},
		{&Bounds{Quotas: limits{"other.units": 1}, Entitlements: grants{"other.sizes": names("s")}}, nil},
	} {
		_, _, _, above, err := ResolveChoice(NewRegistry(true), nil, tc.bounds, nil, nil, choice)
		if err != nil || len(above) != len(tc.want) || len(above) > 0 && !reflect.DeepEqual(above, tc.want) {
			t.Errorf("above the bounds %+v = %q, %v; want %q", tc.bounds, above, err, tc.want)
		}
	}
}

func TestResolveChoice_WrongValuesRefusedWhole(t *testing.T) {
	no := false
	wrong := limits{"databases": -2, "nobodys": 1, "quicbaas.hours": 1}
	catalogue := Catalogue{{ID: "free", Name: "Free"}}
	for _, tc := range []struct {
		name   string
		bounds *Bounds
		choice Choice
		want   []string
	}{
		{
			"bounds", &Bounds{Free: &no, KeepingTime: "-1h", Quotas: wrong}, Choice{Plan: "custom"},
			[]string{"the plan bounds", "has a grace_time", "keeping_time", `"databases"`, `"nobodys"`, `"quicbaas.hours"`},
		},
		{
			"custom plan", &Bounds{},
			Choice{Plan: "custom", Quotas: wrong, Entitlements: grants{"quicbaas.nothing": granted}},
			[]string{"the custom plan", `"databases"`, `"nobodys"`, `"quicbaas.hours"`, `"quicbaas.nothing"`},
		},
		{
			"values beside a plan of the catalogue", &Bounds{}, Choice{Plan: "free", Quotas: limits{"databases": 1}},
			[]string{errChoiceValues.Error()},
		},
		{"no plan", &Bounds{}, Choice{}, []string{"unknown plan"}},
		{"unknown plan", &Bounds{}, Choice{Plan: "pro"}, []string{`unknown plan: "pro"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			quotas, entitlements, free, above, err := ResolveChoice(planRegistry(t), catalogue, tc.bounds, nil, nil, tc.choice)
			if err == nil || quotas != nil || entitlements != nil || free || above != nil {
				t.Fatalf("ResolveChoice = %v, %v, %v, %q, %v; want an error alone", quotas, entitlements, free, above, err)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %q: %v", want, err)
				}
			}
		})
	}

	_, _, _, _, err := ResolveChoice(planRegistry(t), nil, nil, nil, nil, Choice{Plan: "custom", Quotas: wrong})
	wantAs[*UnknownDimensionError](t, err)
	wantAs[*UnlimitedDimensionError](t, err)
	wantAs[*DimensionNameError](t, err)
	_, _, _, _, err = ResolveChoice(planRegistry(t), nil, nil, nil, nil, Choice{Plan: "pro"})
	var unknown *UnknownPlanError
	if !errors.As(err, &unknown) || unknown.ID != "pro" {
		t.Errorf("ResolveChoice = %v, want an *UnknownPlanError with the id", err)
	}
}
