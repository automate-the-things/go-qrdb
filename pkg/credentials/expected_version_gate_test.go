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

package credentials

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// A gate set on the system service is the one every tenant service ForTenant
// derives reports, whether it is set before or after the derivation and
// whatever the system service's strategy (a manual system service derives
// barrier tenant services, which serve the conditional store); a nil gate
// reports active, and the sealed-format gate is a separate holder.
func TestExpectedVersionGate_ReachesTenantServices(t *testing.T) {
	ctx := context.Background()
	for _, strategy := range []string{StrategyBarrier, StrategyManual} {
		t.Run(strategy, func(t *testing.T) {
			var systemStore Store
			if strategy == StrategyBarrier {
				systemStore = seal.NewMemoryBackend()
			}
			system, err := NewCredentialService(&Config{Strategy: strategy}, systemStore, testLogger())
			require.NoError(t, err)
			assert.True(t, system.expectedVersionActive(), "no gate set reports active")

			system.SetExpectedVersionGate(func() bool { return false })
			before, err := system.ForTenant(ctx, "tenant-a", seal.NewMemoryBackend(), newLegacyBarrier(t))
			require.NoError(t, err)
			require.Equal(t, StrategyBarrier, before.Strategy())
			assert.False(t, system.expectedVersionActive(), "the system service follows its gate")
			assert.False(t, before.expectedVersionActive(), "a tenant service derived after the gate was set follows it")

			after, err := system.ForTenant(ctx, "tenant-b", seal.NewMemoryBackend(), newLegacyBarrier(t))
			require.NoError(t, err)
			system.SetExpectedVersionGate(func() bool { return true })
			assert.True(t, before.expectedVersionActive(), "a gate changed after the derivation reaches the tenant service")
			assert.True(t, after.expectedVersionActive(), "a gate changed after the derivation reaches the tenant service")

			system.SetExpectedVersionGate(func() bool { return false })
			assert.False(t, after.expectedVersionActive(), "the tenant service reads the gate on every call")
			assert.True(t, after.sealedFormatActive(), "the expected-version gate is not the sealed-format gate")

			system.SetExpectedVersionGate(nil)
			assert.True(t, system.expectedVersionActive(), "a nil gate reports active")
			assert.True(t, before.expectedVersionActive(), "a nil gate reports active on a tenant service")
			assert.True(t, after.expectedVersionActive(), "a nil gate reports active on a tenant service")

			system.SetSealedFormatGate(func() bool { return false })
			assert.True(t, after.expectedVersionActive(), "the sealed-format gate does not close the expected-version gate")
		})
	}
}
