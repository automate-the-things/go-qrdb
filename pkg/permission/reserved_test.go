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

package permission

import (
	"errors"
	"maps"
	"strings"
	"testing"
)

// reservedProbeAllowed is an ordinary name passed ahead of a reserved one, to
// show that a refused call writes none of its permissions.
const reservedProbeAllowed Permission = "reserved_probe:read"

// assertReservedRefused calls register with an ordinary permission followed by
// a reserved one, for several reserved names, and requires a
// *reservedPrefixError panic naming the reserved one and an unchanged registry.
// snapshot returns a copy of the registry as a set of names; forget removes
// names from it, so a failure here does not leak into other tests.
func assertReservedRefused(
	t *testing.T,
	register func(perms ...Permission),
	snapshot func() map[Permission]struct{},
	forget func(p Permission),
) {
	t.Helper()
	for _, reserved := range []Permission{
		"ext.acme:read",
		"ext.acme.widgets:write",
		"ext.acme:*",
		"ext.:read",
		"ext.acme",
	} {
		t.Run(string(reserved), func(t *testing.T) {
			t.Cleanup(func() {
				forget(reservedProbeAllowed)
				forget(reserved)
			})
			before := snapshot()

			got := recoverPanic(func() { register(reservedProbeAllowed, reserved) })

			err, ok := got.(error)
			if !ok {
				t.Fatalf("registering %q: panic value = %v, want *reservedPrefixError", reserved, got)
			}
			var refused *reservedPrefixError
			if !errors.As(err, &refused) {
				t.Fatalf("registering %q: panic value = %T, want *reservedPrefixError", reserved, err)
			}
			if refused.Permission != reserved {
				t.Errorf("refused permission = %q, want %q", refused.Permission, reserved)
			}
			if msg := refused.Error(); !strings.Contains(msg, string(reserved)) {
				t.Errorf("message %q does not name %q", msg, reserved)
			}
			if !maps.Equal(before, snapshot()) {
				t.Errorf("registering %q was refused but changed the registry", reserved)
			}
		})
	}
}

// recoverPanic runs fn and returns the value it panicked with, or nil.
func recoverPanic(fn func()) (value any) {
	defer func() { value = recover() }()
	fn()
	return nil
}

// nameSet returns the keys of m as a set.
func nameSet[V any](m map[Permission]V) map[Permission]struct{} {
	out := make(map[Permission]struct{}, len(m))
	for p := range m {
		out[p] = struct{}{}
	}
	return out
}

func registrySnapshot() map[Permission]struct{} {
	mu.RLock()
	defer mu.RUnlock()
	return nameSet(registry)
}

func scopeSnapshot() map[Permission]struct{} {
	scopeMu.RLock()
	defer scopeMu.RUnlock()
	return nameSet(scopeRegistry)
}

func roleGrantSnapshot() map[Permission]struct{} {
	roleGrantMu.RLock()
	defer roleGrantMu.RUnlock()
	return nameSet(roleGrantRegistry)
}

func dutySnapshot() map[Permission]struct{} {
	dutyMu.RLock()
	defer dutyMu.RUnlock()
	return nameSet(dutyRegistry)
}

func TestRegister_ReservedPrefixRefused(t *testing.T) {
	assertReservedRefused(t, Register, registrySnapshot,
		func(p Permission) { unregisterForTesting(p) })

	// The prefix is "ext." at the start of the resource and nothing wider.
	for _, p := range []Permission{"ext:read", "external_probe:read", "probe.ext.acme:read", "probe:ext.acme"} {
		t.Run("accepted/"+string(p), func(t *testing.T) {
			t.Cleanup(func() { unregisterForTesting(p) })
			if got := recoverPanic(func() { Register(p) }); got != nil {
				t.Fatalf("Register(%q) panicked: %v", p, got)
			}
			if !IsRegistered(p) {
				t.Errorf("Register(%q) did not register it", p)
			}
		})
	}
}

func TestRegisterScope_ReservedPrefixRefused(t *testing.T) {
	assertReservedRefused(t,
		func(perms ...Permission) { RegisterScope(ScopeSelf, perms...) },
		scopeSnapshot,
		func(p Permission) {
			scopeMu.Lock()
			defer scopeMu.Unlock()
			delete(scopeRegistry, p)
		})
}

func TestRegisterRoleGrant_ReservedPrefixRefused(t *testing.T) {
	// The Security Officer role has refusals of its own; the reserved prefix
	// is reported ahead of them.
	for _, role := range []string{RoleOperator, RoleSO} {
		t.Run(role, func(t *testing.T) {
			assertReservedRefused(t,
				func(perms ...Permission) { RegisterRoleGrant(role, perms...) },
				roleGrantSnapshot,
				func(p Permission) {
					roleGrantMu.Lock()
					defer roleGrantMu.Unlock()
					delete(roleGrantRegistry, p)
				})
		})
	}
}

func TestRegisterDuty_ReservedPrefixRefused(t *testing.T) {
	assertReservedRefused(t,
		func(perms ...Permission) { RegisterDuty(DutyGovernance, perms...) },
		dutySnapshot,
		func(p Permission) {
			dutyMu.Lock()
			defer dutyMu.Unlock()
			delete(dutyRegistry, p)
		})
}

func TestBuiltins_NoneInReservedPrefix(t *testing.T) {
	for name, names := range map[string]map[Permission]struct{}{
		"permission": registrySnapshot(),
		"scope":      scopeSnapshot(),
		"role grant": roleGrantSnapshot(),
		"duty":       dutySnapshot(),
	} {
		if len(names) == 0 {
			t.Errorf("the %s registry is empty: nothing was checked", name)
		}
		for p := range names {
			if inReservedPrefix(p) {
				t.Errorf("%s registry entry %q is inside the reserved prefix %q", name, p, reservedResourcePrefix)
			}
		}
	}
}
