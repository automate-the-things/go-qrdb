// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// A migration keeps its exclusive claim through its own Host reattach: a
// second migration of the tenant started once the first has reattached the
// Host under the keyed barrier is refused, and the first reports success
// (#2615 review 8, finding 8).
func TestTenantHostRegistry_MigrateEncryption_ClaimHeldThroughReattach(t *testing.T) {
	ctx := context.Background()
	_, hostReg, _ := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("review8-claim")),
	}
	var second error
	ran := false
	hostReg.onMigrationReattached = func(tenantID string) {
		if ran {
			return
		}
		ran = true
		second = hostReg.MigrateEncryption(ctx, tenantID, opts)
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); err != nil {
		t.Fatalf("MigrateEncryption = %v", err)
	}
	if !ran {
		t.Fatal("the migration did not reattach its Host")
	}
	if !errors.Is(second, seal.ErrMigrationInProgress) {
		t.Fatalf("a migration started during the first's reattach = %v; want ErrMigrationInProgress", second)
	}
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services after the migration = %v", err)
	}
}
