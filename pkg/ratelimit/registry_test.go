// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ratelimit

import (
	"math"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

func TestRegistry_RegisterAndLookup(t *testing.T) {
	r := NewRegistry()
	policy := Policy{RatePerSecond: 5, Burst: 10}
	r.Register(permission.Permission("kv:put"), policy)

	got, ok := r.Lookup(permission.Permission("kv:put"))
	if !ok {
		t.Fatal("want the registered permission to be found")
	}
	if got != policy {
		t.Fatalf("want %+v, got %+v", policy, got)
	}
}

func TestRegistry_LookupUnregisteredIsUnlimited(t *testing.T) {
	r := NewRegistry()
	if _, ok := r.Lookup(permission.Permission("kv:get")); ok {
		t.Fatal("want an unregistered permission to report ok=false (unlimited)")
	}
}

func TestRegistry_LookupOnNilRegistryIsUnlimited(t *testing.T) {
	var r *Registry
	if _, ok := r.Lookup(permission.Permission("kv:put")); ok {
		t.Fatal("want a nil registry to report ok=false for every permission")
	}
	if entries := r.Entries(); entries != nil {
		t.Fatalf("want a nil registry's Entries to be nil, got %v", entries)
	}
}

func TestRegistry_RegisterPanicsOnEmptyPermission(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("want Register to panic on an empty permission")
		}
	}()
	NewRegistry().Register(permission.Permission(""), Policy{RatePerSecond: 1, Burst: 1})
}

func TestRegistry_RegisterPanicsOnInvalidPolicy(t *testing.T) {
	tests := []struct {
		name   string
		policy Policy
	}{
		{"zero rate", Policy{RatePerSecond: 0, Burst: 5}},
		{"negative rate", Policy{RatePerSecond: -1, Burst: 5}},
		{"zero burst", Policy{RatePerSecond: 5, Burst: 0}},
		{"negative burst", Policy{RatePerSecond: 5, Burst: -1}},
		{"NaN rate", Policy{RatePerSecond: math.NaN(), Burst: 5}},
		{"+Inf rate", Policy{RatePerSecond: math.Inf(1), Burst: 5}},
		{"-Inf rate", Policy{RatePerSecond: math.Inf(-1), Burst: 5}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("want Register to panic on an invalid policy")
				}
			}()
			NewRegistry().Register(permission.Permission("kv:put"), tc.policy)
		})
	}
}

func TestRegistry_RegisterPanicsOnDuplicate(t *testing.T) {
	r := NewRegistry()
	r.Register(permission.Permission("kv:put"), Policy{RatePerSecond: 1, Burst: 1})

	defer func() {
		if recover() == nil {
			t.Fatal("want a duplicate Register to panic")
		}
	}()
	r.Register(permission.Permission("kv:put"), Policy{RatePerSecond: 2, Burst: 2})
}

func TestRegistry_EntriesReturnsAnIndependentCopy(t *testing.T) {
	r := NewRegistry()
	r.Register(permission.Permission("kv:put"), Policy{RatePerSecond: 1, Burst: 1})

	entries := r.Entries()
	if len(entries) != 1 {
		t.Fatalf("want 1 entry, got %d", len(entries))
	}
	entries[permission.Permission("kv:put")] = Policy{RatePerSecond: 99, Burst: 99}

	got, _ := r.Lookup(permission.Permission("kv:put"))
	if got.RatePerSecond == 99 {
		t.Fatal("want mutating the returned map to leave the registry's own state untouched")
	}
}

func TestRegistry_EntriesOnEmptyRegistry(t *testing.T) {
	r := NewRegistry()
	entries := r.Entries()
	if len(entries) != 0 {
		t.Fatalf("want no entries on an empty registry, got %v", entries)
	}
}

func TestRegistry_RegisterMethodAndLookupMethod(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/GetWidget"
	r := NewRegistry()
	policy := Policy{RatePerSecond: 2, Burst: 3}
	r.RegisterMethod(method, policy)

	if got, ok := r.LookupMethod(method); !ok || got != policy {
		t.Fatalf("LookupMethod = %+v, %v; want %+v, true", got, ok, policy)
	}
	if _, ok := r.LookupMethod("/acme.widgets.v1.WidgetService/ListWidgets"); ok {
		t.Fatal("a method no rule names was found")
	}
	if _, ok := r.Lookup(permission.Permission(method)); ok {
		t.Fatal("a method rule answered a permission lookup")
	}
	entries := r.MethodEntries()
	if len(entries) != 1 || entries[method] != policy {
		t.Fatalf("MethodEntries = %v, want only %s", entries, method)
	}
	delete(entries, method)
	if _, ok := r.LookupMethod(method); !ok {
		t.Fatal("editing MethodEntries' result changed the registry")
	}

	var nilRegistry *Registry
	if _, ok := nilRegistry.LookupMethod(method); ok {
		t.Fatal("a nil registry declared a method rule")
	}
	if nilRegistry.MethodEntries() != nil {
		t.Fatal("a nil registry returned method entries")
	}
}

func TestRegistry_RegisterMethodPanics(t *testing.T) {
	valid := Policy{RatePerSecond: 1, Burst: 1}
	for name, register := range map[string]func(*Registry){
		"no leading slash":  func(r *Registry) { r.RegisterMethod("acme.v1.S/M", valid) },
		"no method":         func(r *Registry) { r.RegisterMethod("/acme.v1.S/", valid) },
		"no service":        func(r *Registry) { r.RegisterMethod("//M", valid) },
		"extra segment":     func(r *Registry) { r.RegisterMethod("/acme.v1.S/M/N", valid) },
		"permission name":   func(r *Registry) { r.RegisterMethod("kv:put", valid) },
		"invalid policy":    func(r *Registry) { r.RegisterMethod("/acme.v1.S/M", Policy{}) },
		"NaN rate":          func(r *Registry) { r.RegisterMethod("/acme.v1.S/M", Policy{RatePerSecond: math.NaN(), Burst: 1}) },
		"+Inf rate":         func(r *Registry) { r.RegisterMethod("/acme.v1.S/M", Policy{RatePerSecond: math.Inf(1), Burst: 1}) },
		"duplicate methods": func(r *Registry) { r.RegisterMethod("/acme.v1.S/M", valid); r.RegisterMethod("/acme.v1.S/M", valid) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("RegisterMethod did not panic")
				}
			}()
			register(NewRegistry())
		})
	}
}

func TestRegistry_FreezeMethodsRefusesLaterRules(t *testing.T) {
	r := NewRegistry()
	policy := Policy{RatePerSecond: 1, Burst: 1}
	r.RegisterMethod("/acme.v1.S/M", policy)
	frozen := r.FreezeMethods()
	if len(frozen) != 1 || frozen["/acme.v1.S/M"] != policy {
		t.Fatalf("FreezeMethods = %v, want only /acme.v1.S/M", frozen)
	}
	if again := r.FreezeMethods(); len(again) != 1 {
		t.Fatalf("second FreezeMethods = %v, want the same rules", again)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("RegisterMethod after FreezeMethods did not panic")
			}
		}()
		r.RegisterMethod("/acme.v1.S/N", policy)
	}()
	if _, ok := r.LookupMethod("/acme.v1.S/N"); ok {
		t.Fatal("a rule registered after FreezeMethods is visible to admission")
	}
	var nilRegistry *Registry
	if nilRegistry.FreezeMethods() != nil {
		t.Fatal("a nil registry froze method rules")
	}
}

func TestMethodRuleErrors_NameTheMethodAndPermission(t *testing.T) {
	unknown := (&UnknownMethodError{Method: "/acme.v1.S/M"}).Error()
	if !strings.Contains(unknown, "/acme.v1.S/M") {
		t.Fatalf("UnknownMethodError = %q, want the method named", unknown)
	}
	unenforced := (&UnenforcedMethodRuleError{Method: "/acme.v1.S/M", Transport: "quic"}).Error()
	if !strings.Contains(unenforced, "/acme.v1.S/M") || !strings.Contains(unenforced, "quic") {
		t.Fatalf("UnenforcedMethodRuleError = %q, want the method and listener named", unenforced)
	}
	builtin := (&BuiltinMethodRuleError{Method: "/qrdb.v1.QRDBService/Put", Permission: "kv:put"}).Error()
	if !strings.Contains(builtin, "/qrdb.v1.QRDBService/Put") || !strings.Contains(builtin, "kv:put") {
		t.Fatalf("BuiltinMethodRuleError = %q, want the method and permission named", builtin)
	}
	throttled := (&BuiltinMethodRuleError{Method: "/qrdb.v1.InvitationService/Redeem", ServiceThrottled: true}).Error()
	if !strings.Contains(throttled, "/qrdb.v1.InvitationService/Redeem") || !strings.Contains(throttled, "its own service throttles") ||
		strings.Contains(throttled, "declare the rule on its permission") {
		t.Fatalf("service-throttled BuiltinMethodRuleError = %q, want the method named and no permission to rule on", throttled)
	}
}

// A zero-value Registry, one not made by NewRegistry, takes a method rule
// and answers it.
func TestRegistry_ZeroValueRegisterMethod(t *testing.T) {
	var r Registry
	policy := Policy{RatePerSecond: 1, Burst: 2}
	r.RegisterMethod("/acme.v1.S/M", policy)
	if got, ok := r.LookupMethod("/acme.v1.S/M"); !ok || got != policy {
		t.Fatalf("LookupMethod = %+v, %v; want %+v, true", got, ok, policy)
	}
}

func TestUnenforcedMethodRuleError_NoListenerSaysAuthenticationDisabled(t *testing.T) {
	msg := (&UnenforcedMethodRuleError{Method: "/acme.v1.S/M"}).Error()
	if !strings.Contains(msg, "/acme.v1.S/M") {
		t.Fatalf("UnenforcedMethodRuleError = %q, want the method named", msg)
	}
	if !strings.Contains(msg, "authentication is disabled") {
		t.Fatalf("UnenforcedMethodRuleError = %q, want it to say authentication is disabled", msg)
	}
	named := (&UnenforcedMethodRuleError{Method: "/acme.v1.S/M", Transport: "mcp"}).Error()
	if !strings.Contains(named, "enabled mcp listener") || strings.Contains(named, "authentication is disabled") {
		t.Fatalf("UnenforcedMethodRuleError = %q, want the listener named", named)
	}
}

func TestBuiltinMethodRuleError_ServiceThrottledSaysNoRuleApplies(t *testing.T) {
	msg := (&BuiltinMethodRuleError{Method: "/qrdb.v1.QRDBService/RedeemInvitation", ServiceThrottled: true}).Error()
	if !strings.Contains(msg, "/qrdb.v1.QRDBService/RedeemInvitation") || !strings.Contains(msg, "its own service throttles") {
		t.Fatalf("BuiltinMethodRuleError = %q, want the method named and the service throttle said", msg)
	}
}
