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
