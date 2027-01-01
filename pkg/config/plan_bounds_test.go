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

package config

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// The bounds are read as the file spells them, the dotted name of a layer's
// dimension as one key.
func TestPlanBounds_ReadFromTheFile(t *testing.T) {
	cfg, err := loadYAML(t, `
tenant:
  plan_bounds:
    free: false
    grace_time: 168h
    keeping_time: 720h
    quotas:
      databases: 20
      quicbaas.maxConns: -1
    entitlements:
      dedicated_raft: {granted: true}
      quicbaas.Modes: {names: [a, B]}
`)
	if err != nil {
		t.Fatal(err)
	}
	notFree := false
	want := &quota.Bounds{
		Free: &notFree, GraceTime: "168h", KeepingTime: "720h",
		Quotas: map[string]int64{"databases": 20, "quicbaas.maxConns": -1},
		Entitlements: map[string]quota.EntitlementValue{
			"dedicated_raft": {Granted: true},
			"quicbaas.Modes": {Names: []string{"a", "B"}},
		},
	}
	if !reflect.DeepEqual(cfg.Tenant.PlanBounds, want) {
		t.Errorf("tenant.plan_bounds = %+v, want %+v", cfg.Tenant.PlanBounds, want)
	}
}

// Bounds without a value are given: the deployment's defaults bound a custom
// plan then, and without bounds every one waits for an administrator.
func TestPlanBounds_EmptyIsGiven(t *testing.T) {
	for text, given := range map[string]bool{
		"tenant:\n  signed_init_ttl: 5m\n": false,
		"tenant:\n  plan_bounds:\n":        false,
		"tenant:\n  plan_bounds: {}\n":     true,
	} {
		cfg, err := loadYAML(t, text)
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		if got := cfg.Tenant.PlanBounds != nil; got != given {
			t.Errorf("%q: tenant.plan_bounds given = %v, want %v", text, got, given)
		}
	}
}

func TestPlanBounds_PaidNeedsAGraceTime(t *testing.T) {
	_, err := loadYAML(t, "tenant:\n  plan_bounds: {free: false}\n")
	var invalid *ValidationError
	if !errors.As(err, &invalid) || invalid.Field != "tenant.plan_bounds" || !strings.Contains(err.Error(), "grace_time") {
		t.Errorf("Load = %v, want a *ValidationError of tenant.plan_bounds that names grace_time", err)
	}
	for _, text := range []string{
		"tenant:\n  plan_bounds: {free: false, grace_time: 168h}\n",
		"tenant:\n  plan_bounds: {free: true}\n",
		"tenant:\n  plan_bounds: {quotas: {databases: 20}}\n",
	} {
		if _, err := loadYAML(t, text); err != nil {
			t.Errorf("%q: %v", text, err)
		}
	}
}

func TestPlanBounds_EveryErrorStopsTheStart(t *testing.T) {
	_, err := loadYAML(t, `
tenant:
  plan_bounds:
    free: false
    quotas: {databasez: 1}
    entitlements: {dedicated_rafts: {granted: true}}
`)
	var invalid *ValidationError
	if !errors.As(err, &invalid) || invalid.Field != "tenant.plan_bounds" {
		t.Fatalf("Load = %v, want a *ValidationError of tenant.plan_bounds", err)
	}
	var unknown *quota.UnknownDimensionError
	if !errors.As(err, &unknown) {
		t.Errorf("Load = %v, want an *UnknownDimensionError", err)
	}
	for _, want := range []string{`"databasez"`, `"dedicated_rafts"`, "grace_time"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Load does not report %s: %v", want, err)
		}
	}
}

// A misspelled field of the bounds is refused as any other key is.
func TestPlanBounds_UnknownFieldRefused(t *testing.T) {
	_, err := loadYAML(t, "tenant:\n  plan_bounds:\n    price: 3\n")
	if err == nil || !strings.Contains(err.Error(), "price") {
		t.Errorf("Load = %v, want the key price refused", err)
	}
}
