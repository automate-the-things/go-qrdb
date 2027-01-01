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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

func TestCredentialSealedFormatRequired_ActiveWithoutACluster(t *testing.T) {
	if required := CredentialSealedFormatRequired(nil); required != nil {
		t.Fatalf("CredentialSealedFormatRequired(nil) = %v, want nil (active)", required())
	}
	if required := CredentialSealedFormatRequired(newStandaloneHost()); required != nil {
		t.Fatalf("CredentialSealedFormatRequired(standalone) = %v, want nil (active)", required())
	}
}

func TestCredentialSealedFormatRequired_PlaintextOnAnUngatedCluster(t *testing.T) {
	if CredentialSealedFormatRequired(&membershipHost{})() {
		t.Fatal("sealed format active on a cluster that gates no features, want plaintext")
	}
}

func TestCredentialSealedFormatRequired_FollowsTheGate(t *testing.T) {
	before := gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantUndo: true}}
	if CredentialSealedFormatRequired(before)() {
		t.Fatalf("sealed format active before %s is, want plaintext", featuregate.CredentialSealedValues)
	}
	after := gatedHost{enabled: map[feature.Feature]bool{featuregate.CredentialSealedValues: true}}
	if !CredentialSealedFormatRequired(after)() {
		t.Fatalf("sealed format inactive after %s activated", featuregate.CredentialSealedValues)
	}
}
