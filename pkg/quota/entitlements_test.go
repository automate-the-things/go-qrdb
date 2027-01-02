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
	"strings"
	"testing"
)

// TestEntitlements_AllowsIsolation: a listed isolation mode is allowed, another is not.
func TestEntitlements_AllowsIsolation(t *testing.T) {
	e := &Entitlements{AllowedIsolationModes: []string{IsolationModePrefix, IsolationModeVolume}}
	if !e.AllowsIsolation(IsolationModePrefix) {
		t.Errorf("AllowsIsolation(prefix) = false, want true")
	}
	if !e.AllowsIsolation(IsolationModeVolume) {
		t.Errorf("AllowsIsolation(volume) = false, want true")
	}
	if e.AllowsIsolation(IsolationModeRaft) {
		t.Errorf("AllowsIsolation(raft) = true, want false")
	}
}

// TestEntitlements_AllowsFeature: each known feature follows its entitlement,
// and an unknown feature is refused.
func TestEntitlements_AllowsFeature(t *testing.T) {
	e := &Entitlements{
		AllowDedicatedRaft:        true,
		AllowVolumeStorage:        true,
		AllowSystemManagedBarrier: true,
		AllowDedicatedWAL:         true,
	}
	for _, f := range []string{FeatureDedicatedRaft, FeatureVolumeStorage, FeatureSystemManagedBarrier, FeatureDedicatedWAL} {
		if !e.AllowsFeature(f) {
			t.Errorf("AllowsFeature(%q) = false, want true", f)
		}
	}
	if e.AllowsFeature("nonexistent_feature") {
		t.Errorf("AllowsFeature(unknown) = true, want false (fail closed)")
	}

	denied := &Entitlements{}
	for _, f := range []string{FeatureDedicatedRaft, FeatureVolumeStorage, FeatureSystemManagedBarrier, FeatureDedicatedWAL} {
		if denied.AllowsFeature(f) {
			t.Errorf("AllowsFeature(%q) on zero-value = true, want false", f)
		}
	}
}

// TestDefaultEntitlements returns prefix-only entitlements as a fresh value.
func TestDefaultEntitlements(t *testing.T) {
	d := DefaultEntitlements()
	if !d.AllowsIsolation(IsolationModePrefix) {
		t.Fatalf("default must allow prefix isolation")
	}
	if d.AllowsIsolation(IsolationModeVolume) || d.AllowsIsolation(IsolationModeRaft) {
		t.Fatalf("default must deny volume/raft isolation")
	}
	if d.AllowDedicatedRaft || d.AllowVolumeStorage || d.AllowSystemManagedBarrier {
		t.Fatalf("default must deny dedicated features")
	}
	// Each call returns an independent value safe to mutate.
	d.AllowedIsolationModes = append(d.AllowedIsolationModes, IsolationModeRaft)
	if DefaultEntitlements().AllowsIsolation(IsolationModeRaft) {
		t.Fatalf("DefaultEntitlements returned shared state")
	}
}

// TestEntitlementError_Error pins the message for a feature and for a mode.
func TestEntitlementError_Error(t *testing.T) {
	feat := &EntitlementError{TenantID: "acme", Feature: FeatureDedicatedRaft}
	if got := feat.Error(); !strings.Contains(got, "feature: "+FeatureDedicatedRaft) || !strings.Contains(got, "acme") {
		t.Fatalf("feature Error() = %q", got)
	}
	mode := &EntitlementError{TenantID: "acme", Mode: IsolationModeVolume}
	if got := mode.Error(); !strings.Contains(got, "isolation mode: "+IsolationModeVolume) || !strings.Contains(got, "acme") {
		t.Fatalf("mode Error() = %q", got)
	}
}
