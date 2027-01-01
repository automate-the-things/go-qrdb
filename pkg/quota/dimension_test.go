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
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// countOf returns a count that always answers n.
func countOf(n int64) CountFunc {
	return func(context.Context, string) (int64, error) { return n, nil }
}

// mustRegister declares dimensions the test needs.
func mustRegister(t *testing.T, r *Registry, owner string, dimensions ...Dimension) {
	t.Helper()
	if err := r.Register(owner, dimensions...); err != nil {
		t.Fatalf("Register(%q): %v", owner, err)
	}
}

// wantUse checks the use of a dimension with recorded on the tenant's record.
func wantUse(t *testing.T, r *Registry, name string, recorded, want int64) {
	t.Helper()
	got, err := r.Use(context.Background(), "acme", name, recorded)
	if err != nil || got != want {
		t.Errorf("Use(%q, recorded %d) = %d, %v, want %d", name, recorded, got, err, want)
	}
}

// wantRefusal checks that err is an E, and that its text names the dimension.
func wantRefusal[E error](t *testing.T, what string, err error, name string) E {
	t.Helper()
	var target E
	if !errors.As(err, &target) {
		t.Fatalf("%s: got %T (%v), want %T", what, err, err, target)
	}
	if !strings.Contains(err.Error(), name) {
		t.Errorf("%s: the error does not name %q: %v", what, name, err)
	}
	return target
}

func TestRegistry_NameDeclaredTwiceRefused(t *testing.T) {
	units := Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota, Default: 7}

	t.Run("in two calls", func(t *testing.T) {
		r := NewRegistry(false)
		mustRegister(t, r, "quicbaas", units)
		second := units
		second.Default = 9
		err := r.Register("quicbaas", Dimension{Name: "quicbaas.other", Kind: DimensionSwitch}, second)
		if dup := wantRefusal[*DuplicateDimensionError](t, "second declaration", err, "quicbaas.units"); dup.Owner != "quicbaas" || dup.Count {
			t.Errorf("DuplicateDimensionError = %+v, want owner quicbaas and no count", dup)
		}
		if d, ok := r.Lookup("quicbaas.units"); !ok || d.Default != 7 {
			t.Errorf("the first declaration is not kept: %+v, %v", d, ok)
		}
		if _, ok := r.Lookup("quicbaas.other"); ok {
			t.Error("a refused call declared one of its dimensions")
		}
		wantRefusal[*DuplicateDimensionError](t, "Close", r.Close(), "quicbaas.units")
		wantRefusal[*DuplicateDimensionError](t, "second Close", r.Close(), "quicbaas.units")
	})

	t.Run("in one call", func(t *testing.T) {
		r := NewRegistry(false)
		wantRefusal[*DuplicateDimensionError](t, "Register", r.Register("quicbaas", units, units), "quicbaas.units")
		if _, ok := r.Lookup("quicbaas.units"); ok {
			t.Error("a refused call declared its dimension")
		}
	})

	t.Run("by go-qrdb", func(t *testing.T) {
		r := NewRegistry(false)
		err := r.declare("", []Dimension{{Name: "keys", Unit: "keys", Kind: DimensionQuota}})
		wantRefusal[*DuplicateDimensionError](t, "declare", err, "go-qrdb")
	})
}

func TestRegistry_NameWithoutTheOwnersPrefixRefused(t *testing.T) {
	for _, tc := range []struct{ owner, name string }{
		{"quicbaas", "units"},
		{"quicbaas", "keys"},
		{"quicbaas", "platform.units"},
		{"quicbaas", "quicbaas"},
		{"quicbaas", "quicbaas."},
		{"quicbaas", ".units"},
		{"quicbaas", "quicbaas.units.more"},
		{"quicbaas", ""},
		{"quic.baas", "quic.baas.units"},
		{"", "units"},
		{"", ".units"},
	} {
		r := NewRegistry(true)
		err := r.Register(tc.owner, Dimension{Name: tc.name, Unit: "units", Kind: DimensionQuota})
		var refused *DimensionNameError
		if !errors.As(err, &refused) {
			t.Errorf("Register(%q, %q) = %v, want *DimensionNameError", tc.owner, tc.name, err)
			continue
		}
		if refused.Owner != tc.owner || refused.Reason == "" {
			t.Errorf("Register(%q, %q): %+v does not say who and why", tc.owner, tc.name, refused)
		}
		if err := r.Close(); !errors.As(err, &refused) {
			t.Errorf("Close after Register(%q, %q) = %v, want *DimensionNameError", tc.owner, tc.name, err)
		}
	}

	r := NewRegistry(false)
	wantRefusal[*DimensionNameError](t, "a prefixed name of go-qrdb", r.declare("", []Dimension{{Name: "a.b", Unit: "units", Kind: DimensionQuota}}), "a.b")
}

func TestRegistry_DeclarationThatDoesNotFitItsKindRefused(t *testing.T) {
	for what, d := range map[string]Dimension{
		"no kind":                  {},
		"unknown kind":             {Kind: "limit"},
		"quota default below -1":   {Unit: "units", Kind: DimensionQuota, Default: -2},
		"quota with a grant":       {Unit: "units", Kind: DimensionQuota, DefaultEntitlement: EntitlementValue{Granted: true}},
		"per-item quota, count":    {Unit: "units", Kind: DimensionQuota, PerItem: true, Count: countOf(1)},
		"switch with a number":     {Kind: DimensionSwitch, Default: 1},
		"switch per item":          {Kind: DimensionSwitch, PerItem: true},
		"switch with a count":      {Kind: DimensionSwitch, Count: countOf(1)},
		"switch that grants names": {Kind: DimensionSwitch, DefaultEntitlement: EntitlementValue{Names: []string{"a"}}},
		"set with a number":        {Kind: DimensionSet, Default: 1},
		"set granted as a switch":  {Kind: DimensionSet, DefaultEntitlement: EntitlementValue{Granted: true}},
	} {
		d.Name = "quicbaas.units"
		wantRefusal[*DimensionNameError](t, what, NewRegistry(false).Register("quicbaas", d), "quicbaas.units")
	}
}

func TestRegistry_QuotaWithoutAUnitRefused(t *testing.T) {
	const name = "quicbaas.units"
	for _, unit := range []string{"", " ", "\t\n"} {
		for _, perItem := range []bool{false, true} {
			r := NewRegistry(false)
			err := r.Register("quicbaas", Dimension{Name: name, Unit: unit, Kind: DimensionQuota, PerItem: perItem})
			refused := wantRefusal[*DimensionNameError](t, "Register", err, name)
			if refused.Owner != "quicbaas" || !strings.Contains(refused.Reason, "unit") {
				t.Errorf("unit %q: %+v does not say who and why", unit, refused)
			}
			if _, ok := r.Lookup(name); ok {
				t.Errorf("unit %q: the refused quota is registered", unit)
			}
			wantRefusal[*DimensionNameError](t, "Close", r.Close(), name)
		}
	}

	// Only a quota has a number to give a unit for.
	r := NewRegistry(false)
	mustRegister(t, r, "quicbaas",
		Dimension{Name: "quicbaas.gpu", Kind: DimensionSwitch},
		Dimension{Name: "quicbaas.regions", Kind: DimensionSet})
	if err := r.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestRegistry_ClosedAfterStart(t *testing.T) {
	r := NewRegistry(false)
	mustRegister(t, r, "quicbaas", Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota})
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err := r.Register("platform", Dimension{Name: "platform.vcpus", Unit: "vCPUs", Kind: DimensionQuota})
	if closed := wantRefusal[*RegistryClosedError](t, "Register", err, "platform"); closed.Owner != "platform" {
		t.Errorf("Owner = %q, want platform", closed.Owner)
	}
	if _, ok := r.Lookup("platform.vcpus"); ok {
		t.Error("a dimension was declared after the close")
	}
	wantRefusal[*RegistryClosedError](t, "AddCount", r.AddCount("platform", "keys", countOf(5)), "platform")
	wantUse(t, r, "keys", 1, 1)
	if err := r.Close(); err != nil {
		t.Errorf("a refusal after the close changed the answer of Close: %v", err)
	}
	if _, ok := r.Lookup("quicbaas.units"); !ok {
		t.Error("a dimension declared before the close is not found")
	}
}

// wantBuiltin checks that go-qrdb registered name with the kind.
func wantBuiltin(t *testing.T, r *Registry, name string, kind DimensionKind) Dimension {
	t.Helper()
	d, ok := r.Lookup(name)
	if !ok {
		t.Errorf("dimension %q is not registered", name)
		return d
	}
	if d.Name != name || d.Kind != kind {
		t.Errorf("Lookup(%q) = name %q, kind %q, want kind %q", name, d.Name, d.Kind, kind)
	}
	if kind == DimensionQuota && d.Unit == "" {
		t.Errorf("dimension %q has no unit", name)
	}
	return d
}

func TestRegistry_EveryResourceIsRegistered(t *testing.T) {
	r := NewRegistry(false)
	for resource := range resourceNames {
		wantBuiltin(t, r, resource.String(), DimensionQuota)
	}

	// Every limit of a tenant's record too, so that a new one is not left out.
	limits := 0
	for _, field := range reflect.VisibleFields(reflect.TypeFor[Quotas]()) {
		tag, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if tag == "system_barrier_quota" {
			limits++
			wantBuiltin(t, r, "system_barrier_bytes", DimensionQuota)
		} else if name, ok := strings.CutPrefix(tag, "max_"); ok {
			limits++
			wantBuiltin(t, r, name, DimensionQuota)
		}
	}
	quotas := 0
	for _, d := range builtinDimensions() {
		if d.Kind == DimensionQuota {
			quotas++
		}
	}
	if quotas != limits {
		t.Errorf("go-qrdb registers %d quotas, a tenant's record has %d limits", quotas, limits)
	}
	if err := r.Close(); err != nil {
		t.Errorf("Close of go-qrdb's own dimensions: %v", err)
	}
}

func TestRegistry_EveryEntitlementFieldIsRegistered(t *testing.T) {
	r := NewRegistry(false)
	// Layers holds the entitlements of other owners, which they declare.
	fields := slices.DeleteFunc(reflect.VisibleFields(reflect.TypeFor[Entitlements]()), func(f reflect.StructField) bool {
		return f.Name == "Layers"
	})
	defaults := reflect.ValueOf(*DefaultEntitlements())
	for _, field := range fields {
		tag, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		kind, prefix := DimensionSwitch, "allow_"
		if field.Type.Kind() == reflect.Slice {
			kind, prefix = DimensionSet, "allowed_"
		}
		name, ok := strings.CutPrefix(tag, prefix)
		if !ok {
			t.Errorf("field %s: tag %q does not start with %q", field.Name, tag, prefix)
			continue
		}
		d := wantBuiltin(t, r, name, kind)
		var want EntitlementValue
		if kind == DimensionSet {
			want.Names, _ = defaults.FieldByIndex(field.Index).Interface().([]string)
		} else {
			want.Granted = defaults.FieldByIndex(field.Index).Bool()
		}
		if !reflect.DeepEqual(d.DefaultEntitlement, want) {
			t.Errorf("default of %q = %+v, want that of DefaultEntitlements, %+v", name, d.DefaultEntitlement, want)
		}
	}
	entitlements := 0
	for _, d := range builtinDimensions() {
		if d.Kind != DimensionQuota {
			entitlements++
		}
	}
	if entitlements != len(fields) {
		t.Errorf("go-qrdb registers %d entitlements, Entitlements has %d fields", entitlements, len(fields))
	}
}

func TestRegistry_LookupReturnsACopy(t *testing.T) {
	r := NewRegistry(false)
	names := []string{"one"}
	mustRegister(t, r, "quicbaas", Dimension{Name: "quicbaas.modes", Kind: DimensionSet, DefaultEntitlement: EntitlementValue{Names: names}})
	names[0] = "changed"
	d, _ := r.Lookup("quicbaas.modes")
	if d.DefaultEntitlement.Names[0] != "one" {
		t.Error("the registry shares the names of the declaration")
	}
	d.DefaultEntitlement.Names[0] = "changed"
	if again, _ := r.Lookup("quicbaas.modes"); again.DefaultEntitlement.Names[0] != "one" {
		t.Error("the registry shares its names with a caller")
	}
}

func TestRegistry_UnknownNameKeptWhereProgramsDial(t *testing.T) {
	dialled, composed := NewRegistry(true), NewRegistry(false)

	if _, registered, err := dialled.Limitable("quicbaas.units"); err != nil || registered {
		t.Errorf("dialled: Limitable(quicbaas.units) = registered %v, %v, want kept", registered, err)
	}
	_, _, err := composed.Limitable("quicbaas.units")
	wantRefusal[*UnknownDimensionError](t, "composed", err, "quicbaas.units")

	for _, name := range []string{"key", "", ".units", "quicbaas.", "quicbaas.units.more"} {
		for where, r := range map[string]*Registry{"dialled": dialled, "composed": composed} {
			_, _, err := r.Limitable(name)
			wantRefusal[*UnknownDimensionError](t, where, err, name)
		}
	}

	if d, registered, err := dialled.Limitable("databases"); err != nil || !registered || d.Default != 5 {
		t.Errorf("Limitable(databases) = %+v, %v, %v, want go-qrdb's own", d, registered, err)
	}
	_, err = dialled.Use(context.Background(), "acme", "quicbaas.units", 3)
	wantRefusal[*UnknownDimensionError](t, "Use", err, "quicbaas.units")
	wantRefusal[*UnknownDimensionError](t, "AddCount", dialled.AddCount("platform", "quicbaas.units", countOf(1)), "quicbaas.units")
}

func TestRegistry_UsageKindTakesNoLimitAnywhere(t *testing.T) {
	const name = "quicbaas.egress_bytes"
	r := NewRegistry(true)
	mustRegister(t, r, "quicbaas", Dimension{Name: name, Unit: "bytes", Kind: DimensionUsage})
	if d, ok := r.Lookup(name); !ok || d.Kind != DimensionUsage {
		t.Errorf("Lookup(%q) = %+v, %v, want the usage dimension", name, d, ok)
	}

	_, _, err := r.Limitable(name)
	wantRefusal[*UnlimitedDimensionError](t, "Limitable", err, name)
	_, err = r.Use(context.Background(), "acme", name, 1)
	wantRefusal[*UnlimitedDimensionError](t, "Use", err, name)
	wantRefusal[*UnlimitedDimensionError](t, "AddCount", r.AddCount("platform", name, countOf(1)), name)

	for what, d := range map[string]Dimension{
		"default 1":  {Default: 1},
		"default -1": {Default: -1},
		"per item":   {PerItem: true},
		"grant":      {DefaultEntitlement: EntitlementValue{Granted: true}},
		"count":      {Count: countOf(1)},
	} {
		d.Name, d.Unit, d.Kind = name, "bytes", DimensionUsage
		r := NewRegistry(false)
		wantRefusal[*UnlimitedDimensionError](t, what, r.Register("quicbaas", d), name)
		if _, ok := r.Lookup(name); ok {
			t.Errorf("%s: the refused dimension is registered", what)
		}
		wantRefusal[*UnlimitedDimensionError](t, what+", Close", r.Close(), name)
	}
}

func TestRegistry_PerItemNeedsNoCount(t *testing.T) {
	r := NewRegistry(false)
	mustRegister(t, r, "quicbaas", Dimension{Name: "quicbaas.unit_memory_bytes", Unit: "bytes", Kind: DimensionQuota, PerItem: true})
	for _, name := range []string{"quicbaas.unit_memory_bytes", "replicas_per_group", "vector_dims", "database_size_bytes"} {
		if d, ok := r.Lookup(name); !ok || !d.PerItem || d.Count != nil {
			t.Errorf("Lookup(%q) = %+v, %v, want a per-item quota without a count", name, d, ok)
		}
		wantUse(t, r, name, 4, 0)
	}
	if d, _ := r.Lookup("databases"); d.PerItem {
		t.Error("databases is a per-item quota")
	}
	wantRefusal[*DimensionNameError](t, "AddCount", r.AddCount("platform", "vector_dims", countOf(1)), "vector_dims")
}

func TestRegistry_CountsOfTwoOwnersAdd(t *testing.T) {
	r := NewRegistry(false)
	var tenants []string
	mustRegister(t, r, "quicbaas",
		Dimension{Name: "quicbaas.containers", Unit: "containers", Kind: DimensionQuota, Count: func(_ context.Context, tenantID string) (int64, error) {
			tenants = append(tenants, tenantID)
			return 3, nil
		}},
		Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota})
	for name, n := range map[string]int64{"quicbaas.containers": 4, "quicbaas.units": 5, "keys": 6} {
		if err := r.AddCount("platform", name, countOf(n)); err != nil {
			t.Fatalf("AddCount(%q): %v", name, err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The owner counts, so the use stored on the record is not used.
	wantUse(t, r, "quicbaas.containers", 100, 3+4)
	if !reflect.DeepEqual(tenants, []string{"acme"}) {
		t.Errorf("the owner's count was asked for %v, want acme once", tenants)
	}
	// The owner has no count, so its use is what the record stores.
	wantUse(t, r, "quicbaas.units", 100, 100+5)
	wantUse(t, r, "keys", 100, 100+6)
	wantUse(t, r, "users", 100, 100)
	// Neither a stored use below zero nor an overflow lowers the use.
	wantUse(t, r, "keys", -10, 6)
	wantUse(t, r, "keys", math.MaxInt64-1, math.MaxInt64)
}

// An owner may declare its dimension first and add its count later: Lookup and
// Use then answer as if the declaration had held the count.
func TestRegistry_OwnersLaterCountIsTheDimensionsCount(t *testing.T) {
	r := NewRegistry(false)
	mustRegister(t, r, "quicbaas", Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota})
	wantCount := func(when string, want bool) {
		t.Helper()
		d, ok := r.Lookup("quicbaas.units")
		if !ok || (d.Count != nil) != want {
			t.Fatalf("%s: Lookup = found %v, count %v, want count %v", when, ok, d.Count != nil, want)
		}
	}

	if err := r.AddCount("platform", "quicbaas.units", countOf(4)); err != nil {
		t.Fatalf("AddCount of another layer: %v", err)
	}
	wantCount("with the count of another layer", false)
	wantUse(t, r, "quicbaas.units", 100, 100+4)

	if err := r.AddCount("quicbaas", "quicbaas.units", countOf(3)); err != nil {
		t.Fatalf("AddCount of the owner: %v", err)
	}
	wantCount("with the owner's count", true)
	wantUse(t, r, "quicbaas.units", 100, 4+3)
	d, _ := r.Lookup("quicbaas.units")
	if n, err := d.Count(context.Background(), "acme"); err != nil || n != 3 {
		t.Errorf("Count of Lookup = %d, %v, want the owner's, 3", n, err)
	}
}

func TestRegistry_SecondCountOfOneOwnerRefused(t *testing.T) {
	r := NewRegistry(false)
	mustRegister(t, r, "quicbaas", Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota, Count: countOf(3)})
	if err := r.AddCount("platform", "quicbaas.units", countOf(4)); err != nil {
		t.Fatalf("AddCount: %v", err)
	}
	for _, owner := range []string{"platform", "quicbaas"} {
		err := r.AddCount(owner, "quicbaas.units", countOf(10))
		if dup := wantRefusal[*DuplicateDimensionError](t, owner, err, "quicbaas.units"); !dup.Count || dup.Owner != owner {
			t.Errorf("DuplicateDimensionError = %+v, want a count of %s", dup, owner)
		}
	}
	wantUse(t, r, "quicbaas.units", 0, 3+4)
	wantRefusal[*DuplicateDimensionError](t, "Close", r.Close(), "quicbaas.units")
}

func TestRegistry_CountThatCannotBeAddedRefused(t *testing.T) {
	for what, tc := range map[string]struct {
		owner, name string
		count       CountFunc
	}{
		"no owner":  {"", "keys", countOf(1)},
		"no count":  {"platform", "keys", nil},
		"a switch":  {"platform", "dedicated_raft", countOf(1)},
		"a set":     {"platform", "volume_pools", countOf(1)},
		"per item":  {"platform", "replicas_per_group", countOf(1)},
		"no owner2": {"", "users", nil},
	} {
		r := NewRegistry(false)
		wantRefusal[*DimensionNameError](t, what, r.AddCount(tc.owner, tc.name, tc.count), tc.name)
		wantRefusal[*DimensionNameError](t, what+", Close", r.Close(), tc.name)
	}
	_, err := NewRegistry(false).Use(context.Background(), "acme", "dedicated_raft", 1)
	wantRefusal[*DimensionNameError](t, "Use of a switch", err, "dedicated_raft")
}

func TestRegistry_AddedCountThatFailsRefuses(t *testing.T) {
	down := errors.New("store is down")
	for what, tc := range map[string]struct {
		count CountFunc
		cause error
	}{
		"error":            {func(context.Context, string) (int64, error) { return 0, down }, down},
		"number and error": {func(context.Context, string) (int64, error) { return 2, down }, down},
		"below zero":       {countOf(-1), errNegativeCount},
	} {
		r := NewRegistry(false)
		mustRegister(t, r, "quicbaas", Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota, Count: countOf(3)})
		if err := r.AddCount("platform", "quicbaas.units", tc.count); err != nil {
			t.Fatalf("AddCount: %v", err)
		}
		use, err := r.Use(context.Background(), "acme", "quicbaas.units", 0)
		failed := wantRefusal[*CountUnavailableError](t, what, err, "quicbaas.units")
		if use != 0 || failed.Owner != "platform" || failed.TenantID != "acme" || failed.Name != "quicbaas.units" {
			t.Errorf("%s: use %d, %+v, want no use, owner platform and tenant acme", what, use, failed)
		}
		if !errors.Is(err, tc.cause) {
			t.Errorf("%s: the cause is lost: %v", what, err)
		}
	}
}

// The race detector checks the lock of every method against the others.
// Each method is the first use of a registry that no constructor made.
func TestRegistry_ZeroValueIsARegistry(t *testing.T) {
	units := Dimension{Name: "quicbaas.units", Unit: "units", Kind: DimensionQuota, Default: 7}
	for what, use := range map[string]func(t *testing.T, r *Registry){
		"Register": func(t *testing.T, r *Registry) {
			mustRegister(t, r, "quicbaas", units)
			if d, ok := r.Lookup(units.Name); !ok || d.Default != 7 {
				t.Errorf("Lookup(%q) = %+v, %v, want the declaration", units.Name, d, ok)
			}
		},
		"AddCount": func(t *testing.T, r *Registry) {
			if err := r.AddCount("platform", "keys", countOf(2)); err != nil {
				t.Errorf("AddCount: %v", err)
			}
			wantUse(t, r, "keys", 1, 3)
		},
		"Lookup": func(t *testing.T, r *Registry) {
			wantBuiltin(t, r, "keys", DimensionQuota)
		},
		"Limitable": func(t *testing.T, r *Registry) {
			if d, registered, err := r.Limitable("databases"); err != nil || !registered || d.Default != 5 {
				t.Errorf("Limitable(databases) = %+v, %v, %v, want go-qrdb's own", d, registered, err)
			}
			_, _, err := r.Limitable(units.Name)
			wantRefusal[*UnknownDimensionError](t, "Limitable", err, units.Name)
		},
		"Use": func(t *testing.T, r *Registry) {
			wantUse(t, r, "keys", 4, 4)
		},
		"Close": func(*testing.T, *Registry) {},
	} {
		t.Run(what, func(t *testing.T) {
			var r Registry
			use(t, &r)
			if err := r.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			for _, d := range builtinDimensions() {
				wantBuiltin(t, &r, d.Name, d.Kind)
			}
			wantRefusal[*RegistryClosedError](t, "Register after Close", r.Register("platform", Dimension{Name: "platform.vcpus", Unit: "vCPUs", Kind: DimensionQuota}), "platform")
		})
	}
}

// The race detector checks the first use of a zero value by many callers.
func TestRegistry_ZeroValueConcurrentFirstUse(t *testing.T) {
	var r Registry
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, owner := range []string{"a", "b", "c", "d"} {
		wg.Go(func() {
			<-start
			if err := r.Register(owner, Dimension{Name: owner + ".x", Unit: "x", Kind: DimensionQuota}); err != nil {
				t.Errorf("Register(%q): %v", owner, err)
			}
		})
		wg.Go(func() {
			<-start
			if _, ok := r.Lookup("databases"); !ok {
				t.Error("databases is not registered")
			}
		})
	}
	close(start)
	wg.Wait()
	for _, name := range []string{"a.x", "b.x", "c.x", "d.x", "databases"} {
		wantBuiltin(t, &r, name, DimensionQuota)
	}
	if err := r.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestRegistry_ConcurrentUse(t *testing.T) {
	r := NewRegistry(true)
	var wg sync.WaitGroup
	for _, owner := range []string{"a", "b", "c", "d"} {
		wg.Go(func() {
			if err := r.Register(owner, Dimension{Name: owner + ".x", Unit: "x", Kind: DimensionQuota}); err != nil {
				t.Errorf("Register(%q): %v", owner, err)
			}
			if err := r.AddCount(owner, "keys", countOf(1)); err != nil {
				t.Errorf("AddCount(%q): %v", owner, err)
			}
		})
		wg.Go(func() {
			r.Lookup(owner + ".x")
			if _, _, err := r.Limitable(owner + ".x"); err != nil {
				t.Errorf("Limitable(%q): %v", owner, err)
			}
			if _, err := r.Use(context.Background(), "acme", "keys", 0); err != nil {
				t.Errorf("Use: %v", err)
			}
		})
	}
	wg.Wait()
	wantUse(t, r, "keys", 0, 4)
}
