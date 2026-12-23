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

package service

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// perTenantStores resolves one in-memory store per tenant.
type perTenantStores map[string]*kvstore.MemoryKVStore

func (p perTenantStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	s, ok := p[tenantID]
	if !ok {
		s = kvstore.NewMemoryKVStore()
		p[tenantID] = s
	}
	return s, nil
}

func newTestDEKService(t *testing.T) *DEKService {
	t.Helper()
	registry := keywrap.NewRegistry()
	_ = registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return &fakeKeyWrapProvider{id: keywrap.SoftwareProviderID}, nil
	})
	k, err := dek.NewKeyring(perTenantStores{}, dek.WithKeyWrapRegistry(registry))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewDEKService(k)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func asTenant(id string) context.Context {
	return tenant.WithTenantID(context.Background(), id)
}

func TestNewDEKServiceRefusesANilKeyring(t *testing.T) {
	if _, err := NewDEKService(nil); !errors.Is(err, dek.ErrInvalidInput) {
		t.Fatalf("err = %v, want dek.ErrInvalidInput", err)
	}
}

func TestDEKServiceActsOnTheCallersTenant(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := asTenant("acme")
	s, err := svc.Encrypt(ctx, "", []byte("v"), []byte("aad"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	// Naming the caller's own tenant explicitly is the same operation.
	o, err := svc.Decrypt(ctx, "acme", s.Ciphertext, []byte("aad"))
	if err != nil || !bytes.Equal(o.Plaintext, []byte("v")) {
		t.Fatalf("Decrypt = %q, %v", o.Plaintext, err)
	}
	st, err := svc.Status(ctx, "")
	if err != nil || st.TenantID != "acme" || st.Current != 1 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
}

// TestDEKServiceRefusesCrossTenantForEveryOperation includes the system
// tenant: the system-tenant rule that lifts self-scope permissions across
// tenants does not reach another tenant's keyring.
func TestDEKServiceRefusesCrossTenantForEveryOperation(t *testing.T) {
	svc := newTestDEKService(t)
	s, err := svc.Encrypt(asTenant("acme"), "", []byte("v"), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, caller := range []string{"globex", tenantid.System} {
		ctx := asTenant(caller)
		checks := map[string]error{}
		_, checks["encrypt"] = svc.Encrypt(ctx, "acme", []byte("v"), nil)
		_, checks["decrypt"] = svc.Decrypt(ctx, "acme", s.Ciphertext, nil)
		_, checks["rewrap"] = svc.Rewrap(ctx, "acme", s.Ciphertext, nil)
		_, checks["rotate"] = svc.Rotate(ctx, "acme")
		_, checks["retire"] = svc.Retire(ctx, "acme", 1)
		_, checks["status"] = svc.Status(ctx, "acme")
		for op, err := range checks {
			var ct *dek.CrossTenantError
			if !errors.As(err, &ct) || ct.CallerTenant != caller || ct.RequestedTenant != "acme" {
				t.Errorf("%s as %s: err = %v, want *dek.CrossTenantError", op, caller, err)
			}
		}
	}
}

// TestDEKServiceUnboundCallerIsTheSystemTenant: a context with no tenant
// binding executes against the system tenant, as everywhere else in qrdb.
func TestDEKServiceUnboundCallerIsTheSystemTenant(t *testing.T) {
	svc := newTestDEKService(t)
	st, err := svc.Rotate(context.Background(), "")
	if err != nil || st.TenantID != tenantid.System {
		t.Fatalf("Rotate = %+v, %v", st, err)
	}
	if _, err := svc.Rotate(context.Background(), "acme"); !errors.Is(err, dek.ErrCrossTenant) {
		t.Fatalf("unbound caller naming acme: err = %v, want ErrCrossTenant", err)
	}
}

func TestDEKServiceLifecycle(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := asTenant("acme")
	old, err := svc.Encrypt(ctx, "", []byte("v"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Rotate(ctx, ""); err != nil {
		t.Fatal(err)
	}
	rw, err := svc.Rewrap(ctx, "", old.Ciphertext, nil)
	if err != nil || rw.ToVersion != 2 {
		t.Fatalf("Rewrap = %+v, %v", rw, err)
	}
	if _, err := svc.Retire(ctx, "", 2); !errors.Is(err, dek.ErrRetireCurrentVersion) {
		t.Fatalf("retire current: err = %v", err)
	}
	st, err := svc.Retire(ctx, "", 1)
	if err != nil || st.Versions[0].RetiredAt == nil {
		t.Fatalf("Retire = %+v, %v", st, err)
	}
}

// keyNames returns the names of keys, in order.
func keyNames(keys []dek.KeyInfo) []string {
	names := make([]string, 0, len(keys))
	for _, k := range keys {
		names = append(names, k.Name)
	}
	return names
}

func TestDEKService_CreateKeyAndListKeysAreTenantScoped(t *testing.T) {
	svc := newTestDEKService(t)

	st, err := svc.CreateKey(asTenant("acme"), "", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if st.TenantID != "acme" || st.KeyName != "payments" || st.Current != 1 {
		t.Fatalf("CreateKey status = %+v, want acme/payments at version 1", st)
	}
	// The caller may name its own tenant explicitly.
	if _, err := svc.CreateKey(asTenant("acme"), "acme", "audit"); err != nil {
		t.Fatal(err)
	}
	// One name in two tenants is two keys: globex's "payments" is not taken.
	if _, err := svc.CreateKey(asTenant("globex"), "", "payments"); err != nil {
		t.Fatalf("globex CreateKey(payments): %v", err)
	}
	// A taken name in the caller's own tenant is refused.
	var exists *dek.KeyExistsError
	if _, err := svc.CreateKey(asTenant("acme"), "", "payments"); !errors.As(err, &exists) {
		t.Fatalf("second acme CreateKey(payments): err = %v, want *dek.KeyExistsError", err)
	}

	keys, err := svc.ListKeys(asTenant("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	if got := keyNames(keys); len(got) != 2 || got[0] != "audit" || got[1] != "payments" {
		t.Fatalf("acme ListKeys = %v, want [audit payments]", got)
	}
	for _, k := range keys {
		if k.TenantID != "acme" {
			t.Fatalf("acme ListKeys returned %+v from another tenant", k)
		}
	}
	keys, err = svc.ListKeys(asTenant("globex"), "globex")
	if err != nil {
		t.Fatal(err)
	}
	if got := keyNames(keys); len(got) != 1 || got[0] != "payments" || keys[0].TenantID != "globex" {
		t.Fatalf("globex ListKeys = %+v, want only globex/payments", keys)
	}

	// Another tenant -- the system tenant included -- can neither create in
	// nor list acme's keys.
	for _, caller := range []string{"globex", tenantid.System} {
		ctx := asTenant(caller)
		checks := map[string]error{}
		_, checks["create"] = svc.CreateKey(ctx, "acme", "other")
		_, checks["list"] = svc.ListKeys(ctx, "acme")
		for op, err := range checks {
			var ct *dek.CrossTenantError
			if !errors.As(err, &ct) || ct.CallerTenant != caller || ct.RequestedTenant != "acme" {
				t.Errorf("%s as %s: err = %v, want *dek.CrossTenantError", op, caller, err)
			}
		}
	}
	keys, err = svc.ListKeys(asTenant("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	if got := keyNames(keys); len(got) != 2 {
		t.Fatalf("a refused cross-tenant create changed acme's keys: %v", got)
	}

	// An invalid name is refused before any store access.
	var invalid *dek.InvalidInputError
	if _, err := svc.CreateKey(asTenant("acme"), "", "a/b"); !errors.As(err, &invalid) {
		t.Fatalf("CreateKey(a/b): err = %v, want *dek.InvalidInputError", err)
	}
}

// providerOnly hides every method of the wrapped value but dek.Provider's:
// a composer's device that predates named keys.
type providerOnly struct{ dek.Provider }

func TestDEKService_NamedKeysOnADeviceWithoutThemAreUnsupported(t *testing.T) {
	svc, err := NewDEKService(providerOnly{newTestDEKService(t).provider})
	if err != nil {
		t.Fatal(err)
	}
	ctx := asTenant("acme")
	checks := map[string]error{}
	_, checks["CreateKey"] = svc.CreateKey(ctx, "", "payments")
	_, checks["ListKeys"] = svc.ListKeys(ctx, "")
	for op, err := range checks {
		var unsupported *dek.UnsupportedError
		if !errors.As(err, &unsupported) || unsupported.Op != op || !errors.Is(err, dek.ErrUnsupported) {
			t.Errorf("%s: err = %v, want *dek.UnsupportedError for %s", op, err, op)
		}
	}
	// The tenant check still comes first: another tenant is refused as
	// cross-tenant, not answered with the capability gap.
	var ct *dek.CrossTenantError
	if _, err := svc.CreateKey(ctx, "globex", "payments"); !errors.As(err, &ct) {
		t.Fatalf("cross-tenant CreateKey: err = %v, want *dek.CrossTenantError", err)
	}
	// The default keyring keeps working on such a device.
	if _, err := svc.Encrypt(ctx, "", []byte("v"), nil); err != nil {
		t.Fatalf("default-keyring Encrypt on a provider without named keys: %v", err)
	}
}
