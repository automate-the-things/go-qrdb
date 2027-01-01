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

package permission

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
)

const (
	principalProbe      Permission = "principal_probe:act"
	principalProbeOther Permission = "principal_probe:read"
	principalProbeName             = "probe-service"
)

// registerPrincipalProbes registers the two probe permissions and removes
// them, their marks and their grants when the test ends.
func registerPrincipalProbes(t *testing.T) {
	t.Helper()
	Register(principalProbe, principalProbeOther)
	t.Cleanup(func() {
		unregisterForTesting(principalProbe, principalProbeOther)
		roleGrantMu.Lock()
		defer roleGrantMu.Unlock()
		mu.Lock()
		defer mu.Unlock()
		for _, p := range []Permission{principalProbe, principalProbeOther} {
			delete(principalReserved, p)
			delete(roleGrantRegistry, p)
		}
	})
}

// wantReserveRefused requires that reserving perms for holder panics with a
// *reserveRefusedError naming refused, and returns its message.
func wantReserveRefused(t *testing.T, holder string, refused Permission, perms ...Permission) string {
	t.Helper()
	got := recoverPanic(func() { ReserveFor(holder, perms...) })
	err, _ := got.(error)
	var refusal *reserveRefusedError
	if !errors.As(err, &refusal) {
		t.Fatalf("ReserveFor(%q, %v) panicked with %v, want *reserveRefusedError", holder, perms, got)
	}
	if refusal.Permission != refused || refusal.Holder != holder {
		t.Fatalf("refusal = %+v, want %q refused for %q", refusal, refused, holder)
	}
	if !strings.Contains(refusal.Error(), string(refused)) {
		t.Errorf("message %q does not name %q", refusal.Error(), refused)
	}
	return refusal.Error()
}

func TestReserveFor_AllAndExpandLeaveItOut(t *testing.T) {
	registerPrincipalProbes(t)
	wildcards := []Permission{"principal_probe:*", "*:act", "*:*"}
	for _, w := range wildcards {
		if !slices.Contains(Expand(w), principalProbe) {
			t.Fatalf("precondition: Expand(%q) does not include %q before it is reserved", w, principalProbe)
		}
	}

	ReserveFor(principalProbeName, principalProbe)

	if holder, ok := ReservedHolder(principalProbe); !ok || holder != principalProbeName {
		t.Fatalf("ReservedHolder = %q, %v, want %q, true", holder, ok, principalProbeName)
	}
	if holder, ok := ReservedHolder(principalProbeOther); ok || holder != "" {
		t.Fatalf("ReservedHolder(unmarked) = %q, %v, want none", holder, ok)
	}
	if !IsRegistered(principalProbe) {
		t.Error("a reserved permission is no longer registered")
	}
	all := All()
	if slices.Contains(all, principalProbe) {
		t.Errorf("All() includes the reserved %q", principalProbe)
	}
	if !slices.Contains(all, principalProbeOther) {
		t.Errorf("All() leaves out %q, which is not reserved", principalProbeOther)
	}
	for _, w := range wildcards {
		if slices.Contains(Expand(w), principalProbe) {
			t.Errorf("Expand(%q) includes the reserved %q", w, principalProbe)
		}
	}
	if got := Expand("principal_probe:*"); !slices.Equal(got, []Permission{principalProbeOther}) {
		t.Errorf("Expand(principal_probe:*) = %v, want [%s]", got, principalProbeOther)
	}
	if got := Expand(principalProbe); len(got) != 0 {
		t.Errorf("Expand(%q) = %v, want none", principalProbe, got)
	}
	if got := ExpandAll([]Permission{principalProbe, principalProbeOther, "*:act"}); slices.Contains(got, principalProbe) {
		t.Errorf("ExpandAll includes the reserved %q", principalProbe)
	}
}

func TestReserveFor_SecondHolderRefused(t *testing.T) {
	registerPrincipalProbes(t)
	ReserveFor(principalProbeName, principalProbe)
	ReserveFor(principalProbeName, principalProbe) // the same holder again changes nothing

	msg := wantReserveRefused(t, "other-service", principalProbe, principalProbeOther, principalProbe)
	if !strings.Contains(msg, principalProbeName) {
		t.Errorf("message %q does not name the holder", msg)
	}
	if holder, _ := ReservedHolder(principalProbe); holder != principalProbeName {
		t.Errorf("holder after a refused second mark = %q, want %q", holder, principalProbeName)
	}
	if _, ok := ReservedHolder(principalProbeOther); ok {
		t.Error("a refused call marked one of its permissions")
	}
}

func TestReserveFor_RefusesAMarkThatCannotHold(t *testing.T) {
	registerPrincipalProbes(t)
	wantReserveRefused(t, "", principalProbe, principalProbe)
	wantReserveRefused(t, "admin", principalProbe, principalProbe)
	wantReserveRefused(t, principalProbeName, "principal_probe:*", principalProbe, "principal_probe:*")
	RegisterRoleGrant("admin", principalProbeOther)
	wantReserveRefused(t, principalProbeName, principalProbeOther, principalProbe, principalProbeOther)

	got := recoverPanic(func() { ReserveFor(principalProbeName, principalProbe, "ext.probe:act") })
	err, _ := got.(error)
	var prefix *reservedPrefixError
	if !errors.As(err, &prefix) {
		t.Errorf("reserving an ext. permission panicked with %v, want *reservedPrefixError", got)
	}
	for _, p := range []Permission{principalProbe, principalProbeOther, "principal_probe:*", "ext.probe:act"} {
		if _, ok := ReservedHolder(p); ok {
			t.Errorf("a refused call marked %q", p)
		}
	}
}

func TestRegisterRoleGrant_RefusesAReservedPermission(t *testing.T) {
	registerPrincipalProbes(t)
	ReserveFor(principalProbeName, principalProbe)
	for _, role := range []string{"admin", "custom", principalProbeName} {
		got := recoverPanic(func() { RegisterRoleGrant(role, principalProbeOther, principalProbe) })
		err, _ := got.(error)
		var refused *reservedGrantError
		if !errors.As(err, &refused) {
			t.Fatalf("RegisterRoleGrant(%q) panicked with %v, want *reservedGrantError", role, got)
		}
		if refused.Role != role || refused.Permission != principalProbe || refused.Holder != principalProbeName {
			t.Errorf("refusal = %+v, want %q refused %q", refused, role, principalProbe)
		}
		for _, part := range []string{role, string(principalProbe), principalProbeName} {
			if !strings.Contains(refused.Error(), part) {
				t.Errorf("message %q does not name %q", refused.Error(), part)
			}
		}
	}
	roleGrantMu.RLock()
	defer roleGrantMu.RUnlock()
	for _, p := range []Permission{principalProbe, principalProbeOther} {
		if len(roleGrantRegistry[p]) != 0 {
			t.Errorf("a refused call granted %q to %v", p, roleGrantRegistry[p])
		}
	}
}

// A permission is never both reserved and granted to a role, whichever of
// the two calls comes first.
func TestReserveFor_RacingARoleGrantLeavesOne(t *testing.T) {
	for range 50 {
		t.Run("", func(t *testing.T) {
			registerPrincipalProbes(t)
			var wg sync.WaitGroup
			for _, call := range []func(){
				func() { ReserveFor(principalProbeName, principalProbe) },
				func() { RegisterRoleGrant("admin", principalProbe) },
				func() { All(); Expand("principal_probe:*") },
			} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					recoverPanic(call)
				}()
			}
			wg.Wait()
			_, reserved := ReservedHolder(principalProbe)
			roleGrantMu.RLock()
			granted := len(roleGrantRegistry[principalProbe]) > 0
			roleGrantMu.RUnlock()
			if reserved == granted {
				t.Fatalf("reserved = %v and granted = %v, want exactly one", reserved, granted)
			}
		})
	}
}
