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

package dek

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// tenantWrapKeyring is a keyring whose new keys are wrapped under the
// tenant's own key. named, when set, is registered as "software".
func tenantWrapKeyring(t *testing.T, stores StoreResolver, named keywrap.Provider, opts ...KeyringOption) *Keyring {
	t.Helper()
	opts = append([]KeyringOption{WithProviderID(TenantProviderID)}, opts...)
	if named != nil {
		r := keywrap.NewRegistry()
		if err := r.Register(named.ProviderID(), func() (keywrap.Provider, error) { return named, nil }); err != nil {
			t.Fatalf("Register: %v", err)
		}
		opts = append(opts, WithKeyWrapRegistry(r))
	}
	k, err := NewKeyring(stores, opts...)
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k
}

// storedValue is what tenantID's store holds at key, nil when nothing.
func storedValue(t *testing.T, stores *tenantStores, tenantID, key string) []byte {
	t.Helper()
	store, err := stores.Resolve(context.Background(), tenantID)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	raw, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return bytes.Clone(raw)
}

// wrappingKeyOf is the raw wrapping key of tenantID, which must exist.
func wrappingKeyOf(t *testing.T, stores *tenantStores, tenantID string) []byte {
	t.Helper()
	raw := storedValue(t, stores, tenantID, WrappingKeyStoreKey)
	if len(raw) != 1+KeySize || raw[0] != wrappingKeyFormat {
		t.Fatalf("tenant %q has no usable wrapping key record (%d bytes)", tenantID, len(raw))
	}
	return raw[1:]
}

func TestTenantWrap_KeyRestsInTheTenantsOwnStoreOnly(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := tenantWrapKeyring(t, stores, nil, WithKeyRef(func(string) string { return "elsewhere" }))

	if _, err := k.Status(ctx, "acme"); err != nil {
		t.Fatalf("Status: %v", err)
	}
	if raw := storedValue(t, stores, "acme", WrappingKeyStoreKey); raw != nil {
		t.Fatal("reading the status made a wrapping key")
	}
	sealed := mustEncryptUnder(t, k, "", "s3cret")
	mustCreateKey(t, k, "acme", "db")
	status, err := k.Rotate(ctx, "acme")
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	for _, v := range status.Versions {
		if v.ProviderID != TenantProviderID || v.KeyRef != "acme" {
			t.Fatalf("version %d wrapped under %q/%q, want tenant/acme", v.Version, v.ProviderID, v.KeyRef)
		}
	}
	assertOpens(t, k, "", sealed, "s3cret")

	kek := wrappingKeyOf(t, stores, "acme")
	if _, err := stores.Resolve(ctx, "globex"); err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for id, store := range stores.stores {
		all, err := store.List(ctx, "")
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		for _, key := range all {
			if id == "acme" && key == WrappingKeyStoreKey {
				continue
			}
			if holdsKey(storedValue(t, stores, id, key), kek) {
				t.Fatalf("the wrapping key is also in tenant %q at %q", id, key)
			}
		}
	}
}

func TestTenantWrap_TwoTenantsHaveTwoKeys(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := tenantWrapKeyring(t, stores, nil)
	for _, id := range []string{"acme", "globex"} {
		if _, err := k.Rotate(ctx, id); err != nil {
			t.Fatalf("Rotate(%s): %v", id, err)
		}
	}
	if bytes.Equal(wrappingKeyOf(t, stores, "acme"), wrappingKeyOf(t, stores, "globex")) {
		t.Fatal("two tenants share one wrapping key")
	}

	// A keyring record moved into another tenant's store does not open there,
	// not even beside the wrapping key it was made with.
	globex, _ := stores.Resolve(ctx, "globex")
	for _, key := range []string{keyringStoreKey, WrappingKeyStoreKey} {
		if err := globex.Put(ctx, key, storedValue(t, stores, "acme", key)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := k.Encrypt(ctx, "globex", []byte("x"), nil); !errors.Is(err, ErrKeyWrapFailed) {
			t.Fatalf("Encrypt over acme's %s = %v, want ErrKeyWrapFailed", key, err)
		}
	}
}

// gatedStore holds the first two reads of the wrapping key until both have
// seen that there is none, so both callers go on to make one.
type gatedStore struct {
	*kvstore.MemoryKVStore
	mu    sync.Mutex
	reads int
	both  chan struct{}
}

func (g *gatedStore) Get(ctx context.Context, key string) ([]byte, error) {
	raw, err := g.MemoryKVStore.Get(ctx, key)
	if key != WrappingKeyStoreKey {
		return raw, err
	}
	g.mu.Lock()
	g.reads++
	n := g.reads
	g.mu.Unlock()
	if n == 2 {
		close(g.both)
	}
	if n <= 2 {
		<-g.both
	}
	return raw, err
}

// resolverFunc adapts a function to StoreResolver.
type resolverFunc func(tenantID string) (kvstore.KVStore, error)

func (f resolverFunc) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	return f(tenantID)
}

func TestTenantWrap_ConcurrentFirstUseMakesOneKey(t *testing.T) {
	ctx := context.Background()
	store := &gatedStore{MemoryKVStore: kvstore.NewMemoryKVStore(), both: make(chan struct{})}
	k := tenantWrapKeyring(t, resolverFunc(func(string) (kvstore.KVStore, error) { return store, nil }), nil)

	names := []string{"one", "two"}
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = k.CreateKey(ctx, "acme", name)
		}()
	}
	wg.Wait()
	for i, name := range names {
		if errs[i] != nil {
			t.Fatalf("CreateKey(%s): %v", name, errs[i])
		}
		sealed, err := k.EncryptKey(ctx, "acme", name, []byte(name), nil)
		if err != nil {
			t.Fatalf("EncryptKey(%s): %v", name, err)
		}
		opened, err := k.DecryptKey(ctx, "acme", name, sealed.Ciphertext, nil)
		if err != nil || string(opened.Plaintext) != name {
			t.Fatalf("DecryptKey(%s) = %v, %v", name, opened, err)
		}
	}
}

func TestTenantWrap_SealedTenantIsUnavailable(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := tenantWrapKeyring(t, stores, nil)
	sealed := mustEncryptUnder(t, k, "", "s3cret")

	stores.err = errors.New("tenant is sealed")
	calls := map[string]func(k *Keyring) error{
		"Encrypt":   func(k *Keyring) error { _, err := k.Encrypt(ctx, "acme", []byte("x"), nil); return err },
		"Decrypt":   func(k *Keyring) error { _, err := k.Decrypt(ctx, "acme", sealed.Ciphertext, nil); return err },
		"Rotate":    func(k *Keyring) error { _, err := k.Rotate(ctx, "acme"); return err },
		"RewrapKey": func(k *Keyring) error { _, err := k.RewrapKey(ctx, "acme", "", 1); return err },
	}
	for name, call := range calls {
		if err := call(k); !errors.Is(err, ErrKeyringUnavailable) {
			t.Errorf("%s on a sealed tenant = %v, want ErrKeyringUnavailable", name, err)
		}
	}
	stores.err = nil

	// Sealed after the keyring record was read, before the wrapping key is.
	for name, call := range calls {
		resolved := 0
		late := tenantWrapKeyring(t, resolverFunc(func(id string) (kvstore.KVStore, error) {
			if resolved++; resolved > 1 {
				return nil, errors.New("tenant is sealed")
			}
			return stores.Resolve(ctx, id)
		}), nil)
		if err := call(late); !errors.Is(err, ErrKeyringUnavailable) || errors.Is(err, ErrKeyWrapFailed) {
			t.Errorf("%s on a tenant sealed midway = %v, want ErrKeyringUnavailable alone", name, err)
		}
	}
	assertOpens(t, k, "", sealed, "s3cret")
}

// holdsKey reports whether data carries key raw, in hex or in base64.
func holdsKey(data, key []byte) bool {
	return bytes.Contains(data, key) ||
		bytes.Contains(data, []byte(hex.EncodeToString(key))) ||
		bytes.Contains(data, []byte(base64.StdEncoding.EncodeToString(key)))
}

func TestTenantWrap_NoCallReturnsTheKey(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := tenantWrapKeyring(t, stores, nil)
	var results []any
	add := func(v any, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("call %d: %v", len(results), err)
		}
		results = append(results, v)
	}
	sealed, err := k.Encrypt(ctx, "acme", []byte("x"), nil)
	add(sealed, err)
	add(k.Decrypt(ctx, "acme", sealed.Ciphertext, nil))
	add(k.Rotate(ctx, "acme"))
	add(k.Rewrap(ctx, "acme", sealed.Ciphertext, nil))
	add(k.RewrapKey(ctx, "acme", "", 1))
	add(k.Retire(ctx, "acme", 1))
	add(k.Status(ctx, "acme"))
	add(k.CreateKey(ctx, "acme", "db"))
	add(k.RotateKey(ctx, "acme", "db"))
	add(k.KeyStatus(ctx, "acme", "db"))
	add(k.ListKeys(ctx, "acme"))
	add(k.DisableKey(ctx, "acme", "db"))

	kek := wrappingKeyOf(t, stores, "acme")
	for i, v := range results {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if holdsKey(data, kek) {
			t.Errorf("result %d (%T) carries the wrapping key", i, v)
		}
	}

	// A damaged record is refused, and the error does not quote it.
	store, _ := stores.Resolve(ctx, "acme")
	if err := store.Put(ctx, WrappingKeyStoreKey, kek); err != nil {
		t.Fatalf("Put: %v", err)
	}
	_, err = k.Encrypt(ctx, "acme", []byte("x"), nil)
	if !errors.Is(err, ErrCorruptKeyring) {
		t.Fatalf("Encrypt over a damaged wrapping key = %v, want ErrCorruptKeyring", err)
	}
	if holdsKey([]byte(err.Error()), kek) {
		t.Error("the error carries the wrapping key")
	}
}

func TestTenantWrap_RewrapFromAndToANamedProvider(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	named := &recordingKeyWrapProvider{}
	own := tenantWrapKeyring(t, stores, named)
	locked := tenantWrapKeyring(t, stores, named, WithProviderID(named.ProviderID()))

	sealed := mustEncryptUnder(t, locked, "", "s3cret")
	if raw := storedValue(t, stores, "acme", WrappingKeyStoreKey); raw != nil {
		t.Fatal("a named provider's wrapping made a wrapping key for the tenant")
	}
	// A version the named provider wrapped opens whatever is configured now.
	assertOpens(t, own, "", sealed, "s3cret")

	for _, step := range []struct {
		to   *Keyring
		want string
	}{{own, TenantProviderID}, {locked, named.ProviderID()}, {own, TenantProviderID}} {
		status, err := step.to.RewrapKey(ctx, "acme", "", 1)
		if err != nil {
			t.Fatalf("RewrapKey to %s: %v", step.want, err)
		}
		if got := status.Versions[0].ProviderID; got != step.want {
			t.Fatalf("after the rewrap version 1 is under %q, want %q", got, step.want)
		}
		assertOpens(t, own, "", sealed, "s3cret")
		assertOpens(t, locked, "", sealed, "s3cret")
	}
	// Now only the tenant's store is needed.
	assertOpens(t, tenantWrapKeyring(t, stores, nil), "", sealed, "s3cret")
}

func TestTenantWrap_KeyIsGoneWithTheTenant(t *testing.T) {
	ctx := context.Background()
	stores := newTenantStores()
	k := tenantWrapKeyring(t, stores, nil)
	sealed := mustEncryptUnder(t, k, "", "s3cret")
	oldKey := wrappingKeyOf(t, stores, "acme")
	oldRecord := storedValue(t, stores, "acme", keyringStoreKey)

	// The tenant's store is destroyed, and a tenant of that name made again.
	delete(stores.stores, "acme")
	store, _ := stores.Resolve(ctx, "acme")
	if err := store.Put(ctx, keyringStoreKey, oldRecord); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := k.Decrypt(ctx, "acme", sealed.Ciphertext, nil); !errors.Is(err, ErrKeyWrapFailed) {
		t.Fatalf("Decrypt with no wrapping key = %v, want ErrKeyWrapFailed", err)
	}
	if raw := storedValue(t, stores, "acme", WrappingKeyStoreKey); raw != nil {
		t.Fatal("a failed decrypt made a wrapping key")
	}
	if _, err := k.Rotate(ctx, "acme"); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if bytes.Equal(wrappingKeyOf(t, stores, "acme"), oldKey) {
		t.Fatal("the new tenant got the old tenant's wrapping key")
	}
	if _, err := k.Decrypt(ctx, "acme", sealed.Ciphertext, nil); !errors.Is(err, ErrKeyWrapFailed) {
		t.Fatalf("Decrypt under a new wrapping key = %v, want ErrKeyWrapFailed", err)
	}
}

func TestTenantWrap_ARegistryCannotClaimTheProviderID(t *testing.T) {
	claim := &recordingKEK{id: TenantProviderID}
	r := keywrap.NewRegistry()
	if err := r.Register(claim.id, func() (keywrap.Provider, error) { return claim, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	for name, opt := range map[string]KeyringOption{
		"registry": WithKeyWrapRegistry(r),
		"provider": WithKeyWrapProvider(claim),
	} {
		var taken *keywrap.ProviderAlreadyRegisteredError
		if _, err := NewKeyring(newTenantStores(), opt); !errors.As(err, &taken) || taken.ID != TenantProviderID {
			t.Errorf("%s: NewKeyring = %v, want *keywrap.ProviderAlreadyRegisteredError", name, err)
		}
	}
}
