// Copyright (c) 2025 Jeremy Hahn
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

package seal_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestReplaceTenantBarrierKeepsTheVolumeDataRoot: the encryption-migration
// commit replaces a volume tenant's barrier over the same data, so the
// tenant's data root must resolve through the replacement. A root lost
// here sends the tenant's standalone home to an empty directory and
// refuses the tenant's next migration.
func TestReplaceTenantBarrierKeepsTheVolumeDataRoot(t *testing.T) {
	ctx := context.Background()
	system, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	reg, _, alloc := sealtest.PooledRegistry(t, system)
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	dataRoot, tb, err := reg.RegisterVolumeTenant(ctx, "vt", false)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}

	replacement := seal.WrapTenantBarrier("vt", tb.Barrier())
	if err := reg.ReplaceTenantBarrier("vt", replacement); err != nil {
		t.Fatalf("ReplaceTenantBarrier: %v", err)
	}
	root, got, ok := reg.VolumeTenantDataRoot("vt")
	if !ok || got != replacement || root != dataRoot {
		t.Fatalf("VolumeTenantDataRoot = %q, replacement=%v, %v; want %q through the replacement",
			root, got == replacement, ok, dataRoot)
	}
}
