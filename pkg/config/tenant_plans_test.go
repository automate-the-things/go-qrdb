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

// A plan is read as the file spells it: every field, the dotted name of a
// layer's dimension as one key, and the metadata's keys with their case.
func TestTenantPlans_ReadFromTheFile(t *testing.T) {
	cfg, err := loadYAML(t, `
tenant:
  plans:
    - id: free
      name: Free
    - id: pro
      name: Pro
      description: For a team
      free: false
      metadata:
        displayName: Pro plan
        bullets: [one, Two]
      quotas:
        databases: 20
        quicbaas.maxConns: -1
      entitlements:
        dedicated_raft: {granted: true}
        quicbaas.Modes: {names: [a, B]}
      grace_time: 168h
      keeping_time: 720h
`)
	if err != nil {
		t.Fatal(err)
	}
	notFree := false
	want := quota.Catalogue{
		{ID: "free", Name: "Free"},
		{
			ID: "pro", Name: "Pro", Description: "For a team", Free: &notFree,
			Metadata: map[string]any{"displayName": "Pro plan", "bullets": []any{"one", "Two"}},
			Quotas:   map[string]int64{"databases": 20, "quicbaas.maxConns": -1},
			Entitlements: map[string]quota.EntitlementValue{
				"dedicated_raft": {Granted: true},
				"quicbaas.Modes": {Names: []string{"a", "B"}},
			},
			GraceTime: "168h", KeepingTime: "720h",
		},
	}
	if !reflect.DeepEqual(cfg.Tenant.Plans, want) {
		t.Errorf("tenant.plans = %+v, want %+v", cfg.Tenant.Plans, want)
	}
}

// An empty list is a catalogue without a plan, which is not the same as no
// catalogue: a program that ships its plans offers them only for the second.
func TestTenantPlans_EmptyListIsGiven(t *testing.T) {
	for text, given := range map[string]bool{
		"tenant:\n  signed_init_ttl: 5m\n": false,
		"tenant:\n  plans:\n":              false,
		"tenant:\n  plans: []\n":           true,
	} {
		cfg, err := loadYAML(t, text)
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		if got := cfg.Tenant.Plans != nil; got != given || len(cfg.Tenant.Plans) != 0 {
			t.Errorf("%q: tenant.plans = %#v, want given %v and no plan", text, cfg.Tenant.Plans, given)
		}
	}
}

func TestTenantPlans_UnregisteredDimensionStopsTheStart(t *testing.T) {
	_, err := loadYAML(t, `
tenant:
  plans:
    - id: free
      name: Free
      quotas: {databasez: 1}
    - id: pro
      name: Pro
      free: false
      entitlements: {dedicated_rafts: {granted: true}}
`)
	var invalid *ValidationError
	if !errors.As(err, &invalid) || invalid.Field != "tenant.plans" {
		t.Fatalf("Load = %v, want a *ValidationError of tenant.plans", err)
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

// A misspelled field of a plan is refused as any other key is.
func TestTenantPlans_UnknownFieldRefused(t *testing.T) {
	_, err := loadYAML(t, "tenant:\n  plans:\n    - id: free\n      name: Free\n      price: 3\n")
	if err == nil || !strings.Contains(err.Error(), "price") {
		t.Errorf("Load = %v, want the key price refused", err)
	}
}
