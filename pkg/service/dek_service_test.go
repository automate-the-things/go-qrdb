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
	s, err := svc.Encrypt(ctx, "", "", []byte("v"), []byte("aad"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	// Naming the caller's own tenant explicitly is the same operation.
	o, err := svc.Decrypt(ctx, "acme", "", s.Ciphertext, []byte("aad"))
	if err != nil || !bytes.Equal(o.Plaintext, []byte("v")) {
		t.Fatalf("Decrypt = %q, %v", o.Plaintext, err)
	}
	st, err := svc.Status(ctx, "", "")
	if err != nil || st.TenantID != "acme" || st.Current != 1 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
}

// TestDEKServiceRefusesCrossTenantForEveryOperation includes the system
// tenant: the system-tenant rule that lifts self-scope permissions across
// tenants does not reach another tenant's keyring.
func TestDEKServiceRefusesCrossTenantForEveryOperation(t *testing.T) {
	svc := newTestDEKService(t)
	s, err := svc.Encrypt(asTenant("acme"), "", "", []byte("v"), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, caller := range []string{"globex", tenantid.System} {
		ctx := asTenant(caller)
		checks := map[string]error{}
		_, checks["encrypt"] = svc.Encrypt(ctx, "acme", "", []byte("v"), nil)
		_, checks["decrypt"] = svc.Decrypt(ctx, "acme", "", s.Ciphertext, nil)
		_, checks["rewrap"] = svc.Rewrap(ctx, "acme", s.Ciphertext, nil)
		_, checks["rotate"] = svc.Rotate(ctx, "acme", "")
		_, checks["retire"] = svc.Retire(ctx, "acme", 1)
		_, checks["status"] = svc.Status(ctx, "acme", "")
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
	st, err := svc.Rotate(context.Background(), "", "")
	if err != nil || st.TenantID != tenantid.System {
		t.Fatalf("Rotate = %+v, %v", st, err)
	}
	if _, err := svc.Rotate(context.Background(), "acme", ""); !errors.Is(err, dek.ErrCrossTenant) {
		t.Fatalf("unbound caller naming acme: err = %v, want ErrCrossTenant", err)
	}
}

func TestDEKServiceLifecycle(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := asTenant("acme")
	old, err := svc.Encrypt(ctx, "", "", []byte("v"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Rotate(ctx, "", ""); err != nil {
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

// TestDEKService_DisableKeyAndDestroyKeyAreTenantScoped disables and destroys
// a named key as its own tenant: each verb acts on that key only -- not on
// another key, the default keyring or the same name in another tenant -- and
// another tenant's call, the system tenant's included, changes nothing.
func TestDEKService_DisableKeyAndDestroyKeyAreTenantScoped(t *testing.T) {
	svc := newTestDEKService(t)
	acme, globex := asTenant("acme"), asTenant("globex")
	for _, k := range []struct {
		ctx  context.Context
		name string
	}{{acme, "payments"}, {acme, "audit"}, {globex, "payments"}} {
		if _, err := svc.CreateKey(k.ctx, "", k.name); err != nil {
			t.Fatal(err)
		}
	}
	sealed, err := svc.Encrypt(acme, "", "payments", []byte("card"), nil)
	if err != nil {
		t.Fatal(err)
	}

	// refusedElsewhere asserts neither verb reaches acme's key from another
	// tenant.
	refusedElsewhere := func(when string) {
		t.Helper()
		for _, caller := range []string{"globex", tenantid.System} {
			checks := map[string]error{}
			_, checks["disable"] = svc.DisableKey(asTenant(caller), "acme", "payments")
			_, checks["destroy"] = svc.DestroyKey(asTenant(caller), "acme", "payments")
			for op, err := range checks {
				var ct *dek.CrossTenantError
				if !errors.As(err, &ct) || ct.CallerTenant != caller || ct.RequestedTenant != "acme" {
					t.Errorf("%s: %s as %s: err = %v, want *dek.CrossTenantError", when, op, caller, err)
				}
			}
		}
	}
	// stillUsable asserts the keys the verbs were not aimed at still seal.
	stillUsable := func(when string) {
		t.Helper()
		for who, k := range map[string]struct {
			ctx  context.Context
			name string
		}{"acme/audit": {acme, "audit"}, "acme default": {acme, ""}, "globex/payments": {globex, "payments"}} {
			if _, err := svc.Encrypt(k.ctx, "", k.name, []byte("v"), nil); err != nil {
				t.Errorf("%s: Encrypt under %s: %v", when, who, err)
			}
		}
	}

	refusedElsewhere("enabled")
	st, err := svc.Status(acme, "", "payments")
	if err != nil || st.DisabledAt != nil || st.DestroyedAt != nil {
		t.Fatalf("status after refused cross-tenant calls = %+v, %v; want an enabled key", st, err)
	}

	st, err = svc.DisableKey(acme, "", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if st.TenantID != "acme" || st.KeyName != "payments" || st.DisabledAt == nil || st.DestroyedAt != nil {
		t.Fatalf("DisableKey status = %+v, want acme/payments disabled and not destroyed", st)
	}
	checks := map[string]error{}
	_, checks["encrypt"] = svc.Encrypt(acme, "", "payments", []byte("v"), nil)
	_, checks["decrypt"] = svc.Decrypt(acme, "", "payments", sealed.Ciphertext, nil)
	_, checks["rotate"] = svc.Rotate(acme, "", "payments")
	for op, err := range checks {
		if !errors.Is(err, dek.ErrKeyDisabled) {
			t.Errorf("%s under a disabled key: err = %v, want dek.ErrKeyDisabled", op, err)
		}
	}
	stillUsable("after disable")

	refusedElsewhere("disabled")
	st, err = svc.Status(acme, "", "payments")
	if err != nil || st.DestroyedAt != nil || len(st.Versions) != 1 || st.Versions[0].ProviderID == "" || st.Versions[0].KeyRef == "" {
		t.Fatalf("status of the disabled key = %+v, %v; want its version intact", st, err)
	}

	// The caller may name its own tenant explicitly.
	st, err = svc.DestroyKey(acme, "acme", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if st.TenantID != "acme" || st.KeyName != "payments" || st.DestroyedAt == nil || len(st.Versions) != 1 {
		t.Fatalf("DestroyKey status = %+v, want the acme/payments tombstone", st)
	}
	for _, v := range st.Versions {
		if v.ProviderID != "" || v.KeyRef != "" {
			t.Errorf("destroyed version %d still names provider %q, key ref %q", v.Version, v.ProviderID, v.KeyRef)
		}
	}
	if _, err := svc.Decrypt(acme, "", "payments", sealed.Ciphertext, nil); !errors.Is(err, dek.ErrKeyDestroyed) {
		t.Errorf("Decrypt under a destroyed key: err = %v, want dek.ErrKeyDestroyed", err)
	}
	if _, err := svc.CreateKey(acme, "", "payments"); !errors.Is(err, dek.ErrKeyExists) {
		t.Errorf("CreateKey over a tombstone: err = %v, want dek.ErrKeyExists", err)
	}
	stillUsable("after destroy")

	// The key must exist and its name be valid.
	for op, call := range map[string]func(context.Context, string, string) (*dek.Status, error){
		"disable": svc.DisableKey, "destroy": svc.DestroyKey,
	} {
		if _, err := call(acme, "", "nope"); !errors.Is(err, dek.ErrUnknownKey) {
			t.Errorf("%s of an unknown key: err = %v, want dek.ErrUnknownKey", op, err)
		}
		for _, name := range []string{"", "a/b"} {
			if _, err := call(acme, "", name); !errors.Is(err, dek.ErrInvalidInput) {
				t.Errorf("%s of key name %q: err = %v, want dek.ErrInvalidInput", op, name, err)
			}
		}
	}
}

// TestDEKService_RewrapKeyIsTenantScoped replaces the wrapping of a key as
// its own tenant, and refuses every other tenant's call, the system tenant's
// included.
func TestDEKService_RewrapKeyIsTenantScoped(t *testing.T) {
	svc := newTestDEKService(t)
	acme := asTenant("acme")
	if _, err := svc.CreateKey(acme, "", "payments"); err != nil {
		t.Fatal(err)
	}
	sealed := map[string]*dek.Sealed{}
	for _, name := range []string{"", "payments"} {
		var err error
		if sealed[name], err = svc.Encrypt(acme, "", name, []byte("card"), nil); err != nil {
			t.Fatal(err)
		}
	}

	for _, caller := range []string{"globex", tenantid.System} {
		for _, name := range []string{"", "payments"} {
			var ct *dek.CrossTenantError
			_, err := svc.RewrapKey(asTenant(caller), "acme", name, 1)
			if !errors.As(err, &ct) || ct.CallerTenant != caller || ct.RequestedTenant != "acme" {
				t.Errorf("RewrapKey(acme, %q) as %s: err = %v, want *dek.CrossTenantError", name, caller, err)
			}
		}
	}
	// Naming no tenant reaches the caller's own keyring, not acme's.
	if _, err := svc.RewrapKey(asTenant("globex"), "", "payments", 1); !errors.Is(err, dek.ErrUnknownKey) {
		t.Errorf("RewrapKey(payments) as globex: err = %v, want dek.ErrUnknownKey", err)
	}

	for _, name := range []string{"", "payments"} {
		st, err := svc.RewrapKey(acme, "", name, 1)
		if err != nil || st.TenantID != "acme" || st.KeyName != name || st.Current != 1 {
			t.Fatalf("RewrapKey(%q) = %+v, %v; want acme's key at version 1", name, st, err)
		}
		if got, err := svc.Decrypt(acme, "", name, sealed[name].Ciphertext, nil); err != nil || !bytes.Equal(got.Plaintext, []byte("card")) {
			t.Fatalf("Decrypt(%q) after RewrapKey = %+v, %v; want the sealed value", name, got, err)
		}
	}
}

// TestDEKService_KeyNameRoutesToTheNamedKeyAndEmptyToTheDefault drives
// Status, Rotate, Encrypt and Decrypt with and without a key name over a real
// keyring: the empty name acts on the tenant's default keyring and leaves
// every named key alone, and a name acts on that named key only.
func TestDEKService_KeyNameRoutesToTheNamedKeyAndEmptyToTheDefault(t *testing.T) {
	svc := newTestDEKService(t)
	acme := asTenant("acme")
	if _, err := svc.CreateKey(acme, "", "payments"); err != nil {
		t.Fatal(err)
	}

	// Status: the named key at version 1, the default keyring not yet made.
	named, err := svc.Status(acme, "", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if named.KeyName != "payments" || named.TenantID != "acme" || named.Current != 1 {
		t.Fatalf("Status(payments) = %+v, want acme/payments at version 1", named)
	}
	def, err := svc.Status(acme, "acme", "")
	if err != nil {
		t.Fatal(err)
	}
	if def.KeyName != "" || def.Current != 0 || def.DisabledAt != nil || def.DestroyedAt != nil {
		t.Fatalf("default Status = %+v, want the unmade default keyring with no named-key fields", def)
	}

	// Rotate by name moves only the named key.
	if st, err := svc.Rotate(acme, "", "payments"); err != nil || st.KeyName != "payments" || st.Current != 2 {
		t.Fatalf("Rotate(payments) = %+v, %v; want payments at version 2", st, err)
	}
	if st, err := svc.Status(acme, "", ""); err != nil || st.Current != 0 {
		t.Fatalf("default Status after a named Rotate = %+v, %v; want version 0", st, err)
	}
	// Rotate without a name moves only the default keyring.
	if st, err := svc.Rotate(acme, "", ""); err != nil || st.KeyName != "" || st.Current != 1 {
		t.Fatalf("default Rotate = %+v, %v; want the default keyring at version 1", st, err)
	}
	if st, err := svc.Status(acme, "", "payments"); err != nil || st.Current != 2 {
		t.Fatalf("Status(payments) after a default Rotate = %+v, %v; want version 2", st, err)
	}

	// Encrypt and decrypt by name use the named key's current version; the
	// default keyring cannot open that ciphertext, nor the named key the
	// default keyring's.
	sealedNamed, err := svc.Encrypt(acme, "", "payments", []byte("card"), []byte("aad"))
	if err != nil {
		t.Fatal(err)
	}
	if sealedNamed.Version != 2 {
		t.Fatalf("named Encrypt version = %d, want 2", sealedNamed.Version)
	}
	opened, err := svc.Decrypt(acme, "", "payments", sealedNamed.Ciphertext, []byte("aad"))
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("card")) || opened.Version != 2 {
		t.Fatalf("named Decrypt = %+v, %v; want card at version 2", opened, err)
	}
	if _, err := svc.Decrypt(acme, "", "", sealedNamed.Ciphertext, []byte("aad")); !errors.Is(err, dek.ErrMalformedCiphertext) {
		t.Fatalf("default Decrypt of a named ciphertext: err = %v, want dek.ErrMalformedCiphertext", err)
	}
	sealedDef, err := svc.Encrypt(acme, "", "", []byte("row"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if sealedDef.Version != 1 {
		t.Fatalf("default Encrypt version = %d, want 1", sealedDef.Version)
	}
	if _, err := svc.Decrypt(acme, "", "payments", sealedDef.Ciphertext, nil); !errors.Is(err, dek.ErrMalformedCiphertext) {
		t.Fatalf("named Decrypt of a default ciphertext: err = %v, want dek.ErrMalformedCiphertext", err)
	}
	if o, err := svc.Decrypt(acme, "", "", sealedDef.Ciphertext, nil); err != nil || !bytes.Equal(o.Plaintext, []byte("row")) {
		t.Fatalf("default Decrypt = %+v, %v; want row", o, err)
	}

	// A name the tenant does not hold is unknown on every verb, and one
	// tenant's name is not another's: globex holds no "payments".
	for caller, ctx := range map[string]context.Context{"acme": acme, "globex": asTenant("globex")} {
		name := "payments"
		if caller == "acme" {
			name = "unknown"
		}
		checks := map[string]error{}
		_, checks["status"] = svc.Status(ctx, "", name)
		_, checks["rotate"] = svc.Rotate(ctx, "", name)
		_, checks["encrypt"] = svc.Encrypt(ctx, "", name, []byte("v"), nil)
		_, checks["decrypt"] = svc.Decrypt(ctx, "", name, sealedNamed.Ciphertext, []byte("aad"))
		for op, err := range checks {
			var unknown *dek.UnknownKeyError
			if !errors.As(err, &unknown) || !errors.Is(err, dek.ErrUnknownKey) {
				t.Errorf("%s %s(%s): err = %v, want *dek.UnknownKeyError", caller, op, name, err)
			}
		}
	}

	// An invalid name is refused as invalid input on every verb.
	invalid := map[string]error{}
	_, invalid["status"] = svc.Status(acme, "", "a/b")
	_, invalid["rotate"] = svc.Rotate(acme, "", "a/b")
	_, invalid["encrypt"] = svc.Encrypt(acme, "", "a/b", []byte("v"), nil)
	_, invalid["decrypt"] = svc.Decrypt(acme, "", "a/b", sealedNamed.Ciphertext, nil)
	for op, err := range invalid {
		if !errors.Is(err, dek.ErrInvalidInput) {
			t.Errorf("%s(a/b): err = %v, want dek.ErrInvalidInput", op, err)
		}
	}

	// Another tenant, the system tenant included, cannot reach acme's named
	// key by naming acme.
	for _, caller := range []string{"globex", tenantid.System} {
		ctx := asTenant(caller)
		checks := map[string]error{}
		_, checks["status"] = svc.Status(ctx, "acme", "payments")
		_, checks["rotate"] = svc.Rotate(ctx, "acme", "payments")
		_, checks["encrypt"] = svc.Encrypt(ctx, "acme", "payments", []byte("v"), nil)
		_, checks["decrypt"] = svc.Decrypt(ctx, "acme", "payments", sealedNamed.Ciphertext, []byte("aad"))
		for op, err := range checks {
			var ct *dek.CrossTenantError
			if !errors.As(err, &ct) || ct.CallerTenant != caller || ct.RequestedTenant != "acme" {
				t.Errorf("%s as %s: err = %v, want *dek.CrossTenantError", op, caller, err)
			}
		}
	}
	if st, err := svc.Status(acme, "", "payments"); err != nil || st.Current != 2 {
		t.Fatalf("a refused cross-tenant rotate changed acme/payments: %+v, %v", st, err)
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
	_, checks["DisableKey"] = svc.DisableKey(ctx, "", "payments")
	_, checks["DestroyKey"] = svc.DestroyKey(ctx, "", "payments")
	// A key name on the crypto verbs needs the named-key interface too.
	_, checks["KeyStatus"] = svc.Status(ctx, "", "payments")
	_, checks["RotateKey"] = svc.Rotate(ctx, "", "payments")
	_, checks["EncryptKey"] = svc.Encrypt(ctx, "", "payments", []byte("v"), nil)
	_, checks["DecryptKey"] = svc.Decrypt(ctx, "", "payments", []byte("v"), nil)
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
	if _, err := svc.Encrypt(ctx, "", "", []byte("v"), nil); err != nil {
		t.Fatalf("default-keyring Encrypt on a provider without named keys: %v", err)
	}
}

// TestDEKService_RewrapKeyOnADeviceWithoutItIsUnsupported: a device that
// cannot replace a wrapping says so, for the default keyring too, after the
// tenant check.
func TestDEKService_RewrapKeyOnADeviceWithoutItIsUnsupported(t *testing.T) {
	svc, err := NewDEKService(providerOnly{newTestDEKService(t).provider})
	if err != nil {
		t.Fatal(err)
	}
	ctx := asTenant("acme")
	for _, name := range []string{"", "payments"} {
		var unsupported *dek.UnsupportedError
		if _, err := svc.RewrapKey(ctx, "", name, 1); !errors.As(err, &unsupported) || unsupported.Op != "RewrapKey" || !errors.Is(err, dek.ErrUnsupported) {
			t.Errorf("RewrapKey(%q): err = %v, want *dek.UnsupportedError for RewrapKey", name, err)
		}
	}
	var ct *dek.CrossTenantError
	if _, err := svc.RewrapKey(ctx, "globex", "", 1); !errors.As(err, &ct) {
		t.Fatalf("cross-tenant RewrapKey: err = %v, want *dek.CrossTenantError", err)
	}
}
