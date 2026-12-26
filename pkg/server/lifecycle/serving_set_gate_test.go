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
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A host that gates nothing records a placement policy only when this build
// enforces one: until then the policy is refused as on a cluster that has not
// activated the feature, never accepted and ignored.
func TestServingSetPlacementRequired_AnUngatedHostFollowsTheBuild(t *testing.T) {
	supported := slices.Contains(featuregate.Supported(), featuregate.ServingSetPlacement)
	for name, host := range map[string]service.Host{"standalone": newStandaloneHost(), "no host": nil} {
		t.Run(name, func(t *testing.T) {
			var err error
			if required := servingSetPlacementRequired(host); required != nil {
				err = required()
			}
			var notActive *feature.NotActiveError
			if refused := errors.As(err, &notActive) && notActive.Feature == featuregate.ServingSetPlacement; refused == supported {
				t.Fatalf("required = %v on a build that supports the feature: %t", err, supported)
			}
		})
	}
}

// A feature this build supports is not refused on a host that gates nothing.
func TestFeatureRequired_NilForASupportedFeatureOnAnUngatedHost(t *testing.T) {
	if required := featureRequired(newStandaloneHost(), featuregate.PerNodeBarrierKeys); required != nil {
		t.Fatalf("featureRequired = %v, want nil: the build supports the feature", required())
	}
}
