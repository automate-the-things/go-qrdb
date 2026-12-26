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

package seal

import (
	"context"
	"errors"
	"testing"
)

// A registration that fails after it opened the tenant's Pebble store --
// here on a malformed root key -- closes the store again, so no handle and
// directory lock outlive the barrier it never published, and the tenant is
// not refused as a duplicate afterwards (#2615 review 10, findings 2 and 5).
func TestReattachVolumeTenant_FailedRegistrationClosesItsStore(t *testing.T) {
	reg, _, perTenantReg := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	const id = "vol-malformed"
	reserveVolumeTenant(t, reg, id)
	if _, _, err := reg.RegisterVolumeTenant(ctx, id, true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, id, Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	storage, err := perTenantReg.Get(id)
	if err != nil {
		t.Fatalf("perTenantReg.Get: %v", err)
	}
	rootKey := id + "/" + reg.tenantBarrierConfig(id).RootKeyPath
	if err := NewStorageAdapter(storage).Put(ctx, rootKey, []byte(`{}`)); err != nil {
		t.Fatalf("Put(%s): %v", rootKey, err)
	}
	if err := reg.ReleaseTenant(ctx, id); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}

	if _, tb, err := reg.ReattachVolumeTenant(ctx, id, true); !errors.Is(err, ErrCorruptRootKey) || tb != nil {
		t.Fatalf("ReattachVolumeTenant over a malformed root key = %v, %v; want ErrCorruptRootKey", tb, err)
	}
	if _, err := reg.GetTenant(id); err == nil {
		t.Fatal("a barrier was published over a malformed root key")
	}
	if _, err := perTenantReg.Get(id); err == nil {
		t.Fatal("the failed registration left the tenant's store open")
	}
	// A retry finds the same refusal, not a duplicate registration.
	if _, _, err := reg.ReattachVolumeTenant(ctx, id, true); !errors.Is(err, ErrCorruptRootKey) {
		t.Fatalf("retried ReattachVolumeTenant = %v; want ErrCorruptRootKey", err)
	}
}

// The pooled registration closes the store it opened when the barrier
// cannot be built over it, as registerVolumeTenant does (#2615 review 10,
// finding 5).
func TestRegisterTenant_PooledFailureClosesItsStore(t *testing.T) {
	reg, _, perTenantReg := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	const id = "pooled-no-strategy"
	reserveVolumeTenant(t, reg, id)
	// No strategy: the barrier cannot be built over the opened store.
	if tb, err := reg.RegisterTenant(ctx, id, nil, BarrierConfig{RootKeyPath: "root-key"}); err == nil || tb != nil {
		t.Fatalf("RegisterTenant without a strategy = %v, %v; want an error", tb, err)
	}
	if _, err := perTenantReg.Get(id); err == nil {
		t.Fatal("the failed pooled registration left the tenant's store open")
	}
}
