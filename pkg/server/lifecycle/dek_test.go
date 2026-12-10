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

package lifecycle_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// keyringRecordKey is where the keyring record lands inside a tenant's
// resolved store (pkg/dek's keyringStoreKey).
const keyringRecordKey = "__sys:dek/keyring"

// fakeSoftwareKeyWrapProvider is a same-shaped test double claiming the
// built-in "software" provider ID with a WORKING identity Wrap/Unwrap --
// unlike softwareIDKeyWrapProvider (lifecycle_test.go), whose Wrap/Unwrap
// are never meant to be reached. It lets a test exercise the tenant DEK
// keyring's real Encrypt/Decrypt round trip with no filesystem key
// directory, exactly as pkg/dek's own tests do.
type fakeSoftwareKeyWrapProvider struct{}

func (fakeSoftwareKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (fakeSoftwareKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	out := make([]byte, len(dek))
	copy(out, dek)
	return out, nil
}

func (fakeSoftwareKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	out := make([]byte, len(wrapped))
	copy(out, wrapped)
	return out, nil
}

// fakeSoftwareKeyWrapRegistry returns a Registry pre-populated with
// fakeSoftwareKeyWrapProvider under the built-in "software" ID. Passed as
// Infra.KeyWrapRegistry (never Infra.KeyWrapProvider, whose own ID would
// collide with the Backup service's own lazily-registered default
// "software" factory -- see TestBuildServices_KeyWrapProviderCollidingWithTheDefaultIsRefused),
// it lets BuildServices' tests exercise a real Encrypt/Decrypt round trip
// -- for the DEK keyring and for Backup alike -- with no filesystem key
// directory.
func fakeSoftwareKeyWrapRegistry() keywrap.Registry {
	r := keywrap.NewRegistry()
	_ = r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return fakeSoftwareKeyWrapProvider{}, nil
	})
	return r
}

// TestBuildServices_DEKIsWrappedByTheTenantsBarrier runs the seal-ENABLED
// branch with a barrier-isolated tenant on a standalone node: the keyring
// record sits in the tenant's home store, its own barrier, and nowhere in the
// system store; a sealed tenant barrier makes the keyring unreachable until it
// is unsealed — after which the earlier ciphertext still decrypts.
func TestBuildServices_DEKIsWrappedByTheTenantsBarrier(t *testing.T) {
	node, registry := buildRoutedIAMNode(t)
	if node.DEK == nil {
		t.Fatal("DEK is nil on a seal-enabled node")
	}
	ctx := context.Background()
	const id = "vault-tenant"
	if _, err := node.Tenant.CreateTenant(ctx, id, "Vault Tenant", tenant.IsolationBarrier, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := registry.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	caller := tenant.WithTenantID(ctx, id)
	sealed, err := node.DEK.Encrypt(caller, "", []byte("s3cret"), nil)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}

	for _, key := range []string{
		keyringRecordKey,
		tenant.IdentityNamespace(id) + keyringRecordKey,
	} {
		if raw, err := node.KV.Get(ctx, key); err == nil && len(raw) > 0 {
			t.Fatalf("the isolated tenant's keyring record is in the system store at %q", key)
		}
	}
	tb, err := registry.GetTenant(id)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if raw, err := tb.Get(ctx, tenant.HomeName+"/"+keyringRecordKey); err != nil || len(raw) == 0 {
		t.Fatalf("keyring record not in the tenant's home store: %v", err)
	}

	if err := registry.SealTenant(id); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := node.DEK.Decrypt(caller, "", sealed.Ciphertext, nil); !errors.Is(err, dek.ErrKeyringUnavailable) {
		t.Fatalf("sealed tenant: err = %v, want ErrKeyringUnavailable", err)
	}
	if err := registry.UnsealTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	opened, err := node.DEK.Decrypt(caller, "", sealed.Ciphertext, nil)
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("s3cret")) {
		t.Fatalf("Decrypt after unseal = %v, %v", opened, err)
	}
	if _, err := node.DEK.Status(tenant.WithTenantID(ctx, "globex"), id); !errors.Is(err, dek.ErrCrossTenant) {
		t.Fatalf("cross-tenant: %v, want ErrCrossTenant", err)
	}

	// Deleting the tenant leaves no keyring behind: the home store goes with
	// the tenant's barrier.
	if err := node.Tenant.DeleteTenant(ctx, id); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	if _, err := registry.GetTenant(id); err == nil {
		t.Fatal("the deleted tenant's barrier, and with it its home store, is still registered")
	}
	if _, err := node.DEK.Decrypt(caller, "", sealed.Ciphertext, nil); err == nil {
		t.Fatal("a deleted tenant's ciphertext still decrypts")
	}
}
