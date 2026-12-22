// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

func TestCredentialExpectedVersionRequired_ActiveWithoutACluster(t *testing.T) {
	if required := CredentialExpectedVersionRequired(nil); required != nil {
		t.Fatalf("CredentialExpectedVersionRequired(nil) = %v, want nil (active)", required())
	}
	if required := CredentialExpectedVersionRequired(newStandaloneHost()); required != nil {
		t.Fatalf("CredentialExpectedVersionRequired(standalone) = %v, want nil (active)", required())
	}
}

func TestCredentialExpectedVersionRequired_RefusedOnAnUngatedCluster(t *testing.T) {
	if CredentialExpectedVersionRequired(&membershipHost{})() {
		t.Fatal("expected-version store allowed on a cluster that gates no features, want refused")
	}
}

// The check follows featuregate.CredentialStoreRaisesVersion alone: another
// active feature, the sealed value format's included, does not open it.
func TestCredentialExpectedVersionRequired_FollowsTheGate(t *testing.T) {
	before := gatedHost{enabled: map[feature.Feature]bool{featuregate.CredentialSealedValues: true, featuregate.TenantUndo: true}}
	if CredentialExpectedVersionRequired(before)() {
		t.Fatalf("expected-version store allowed before %s is active, want refused", featuregate.CredentialStoreRaisesVersion)
	}
	after := gatedHost{enabled: map[feature.Feature]bool{featuregate.CredentialStoreRaisesVersion: true}}
	if !CredentialExpectedVersionRequired(after)() {
		t.Fatalf("expected-version store refused after %s activated", featuregate.CredentialStoreRaisesVersion)
	}
}
