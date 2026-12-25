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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// fakeDEKKeyWrapProvider is a same-shaped keywrap.Provider test double --
// it "wraps" by copying bytes verbatim, the identical shape
// pkg/keywrap's own fakeHardwareProvider test double uses.
type fakeDEKKeyWrapProvider struct{}

func (fakeDEKKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (fakeDEKKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	out := make([]byte, len(dek))
	copy(out, dek)
	return out, nil
}

func (fakeDEKKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	out := make([]byte, len(wrapped))
	copy(out, wrapped)
	return out, nil
}

// testDEKKeyWrapRegistry returns a Registry whose "software" entry is
// fakeDEKKeyWrapProvider, so a test gets a fully working DEK keyring with
// no filesystem key directory.
func testDEKKeyWrapRegistry() keywrap.Registry {
	r := keywrap.NewRegistry()
	_ = r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return fakeDEKKeyWrapProvider{}, nil
	})
	return r
}

// dekStores resolves one in-memory store per tenant.
type dekStores map[string]*kvstore.MemoryKVStore

func (d dekStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	s, ok := d[tenantID]
	if !ok {
		s = kvstore.NewMemoryKVStore()
		d[tenantID] = s
	}
	return s, nil
}

// newDEKTransport returns an embedded transport over the production keyring
// service.
func newDEKTransport(t *testing.T) *Transport {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	return newExtTransport(t, WithDEKService(svc))
}

func TestEmbeddedDEK_RefusesAnotherTenant(t *testing.T) {
	tr := newDEKTransport(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{TenantID: "globex", Plaintext: []byte("x")})
	if !errors.Is(err, dek.ErrCrossTenant) {
		t.Fatalf("err = %v, want dek.ErrCrossTenant", err)
	}
}

func TestEmbeddedDEK_CreateKeyAndListKeys(t *testing.T) {
	tr := newDEKTransport(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	key, err := tr.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "payments"})
	if err != nil || key.Name != "payments" || key.TenantID != "acme" || key.CurrentVersion != 1 {
		t.Fatalf("TenantDEKCreateKey = %+v, %v", key, err)
	}
	var ke *dek.KeyExistsError
	if _, err := tr.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "payments"}); !errors.As(err, &ke) {
		t.Fatalf("second create: %v, want KeyExistsError", err)
	}
	if _, err := tr.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{TenantID: "globex", KeyName: "x"}); !errors.Is(err, dek.ErrCrossTenant) {
		t.Fatalf("cross-tenant create: %v, want dek.ErrCrossTenant", err)
	}
	var list *transport.TenantDEKListKeysResponse
	if err := tr.Request(ctx, "TenantDEKListKeys", &transport.TenantDEKRequest{}, &list); err != nil || list == nil ||
		len(list.Keys) != 1 || list.Keys[0].Name != "payments" {
		t.Fatalf("Request(TenantDEKListKeys) = %+v, %v", list, err)
	}
	for op, err := range map[string]error{
		"create": second(tr.TenantDEKCreateKey(ctx, nil)),
		"list":   second(tr.TenantDEKListKeys(ctx, nil)),
	} {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil): %v", op, err)
		}
	}
}

func TestEmbeddedDEK_DisableKeyAndDestroyKey(t *testing.T) {
	tr := newDEKTransport(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	name := &transport.TenantDEKKeyRequest{KeyName: "payments"}
	if _, err := tr.TenantDEKCreateKey(ctx, name); err != nil {
		t.Fatal(err)
	}
	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card")})
	if err != nil {
		t.Fatal(err)
	}
	cross := &transport.TenantDEKKeyRequest{TenantID: "globex", KeyName: "payments"}
	for op, call := range map[string]func(context.Context, *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error){
		"disable": tr.TenantDEKDisableKey, "destroy": tr.TenantDEKDestroyKey,
	} {
		var nre *transport.NilRequestError
		if err := second(call(ctx, nil)); !errors.As(err, &nre) {
			t.Errorf("%s(nil): %v, want NilRequestError", op, err)
		}
		if err := second(call(ctx, cross)); !errors.Is(err, dek.ErrCrossTenant) {
			t.Errorf("cross-tenant %s: %v, want dek.ErrCrossTenant", op, err)
		}
		if err := second(call(ctx, &transport.TenantDEKKeyRequest{KeyName: "nope"})); !errors.Is(err, dek.ErrUnknownKey) {
			t.Errorf("%s of an unknown key: %v, want dek.ErrUnknownKey", op, err)
		}
	}

	st, err := tr.TenantDEKDisableKey(ctx, name)
	if err != nil || st.KeyName != "payments" || st.DisabledAt == nil || st.DestroyedAt != nil {
		t.Fatalf("TenantDEKDisableKey = %+v, %v; want payments disabled and not destroyed", st, err)
	}
	for op, err := range map[string]error{
		"encrypt": second(tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("x")})),
		"decrypt": second(tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: enc.Ciphertext})),
	} {
		if !errors.Is(err, dek.ErrKeyDisabled) {
			t.Errorf("%s under a disabled key: %v, want dek.ErrKeyDisabled", op, err)
		}
	}

	// The generic Request path reaches the same method.
	var destroyed *transport.TenantDEKStatusResponse
	if err := tr.Request(ctx, "TenantDEKDestroyKey", name, &destroyed); err != nil || destroyed == nil ||
		destroyed.DestroyedAt == nil || len(destroyed.Versions) != 1 {
		t.Fatalf("Request(TenantDEKDestroyKey) = %+v, %v; want the payments tombstone", destroyed, err)
	}
	if v := destroyed.Versions[0]; v.ProviderID != "" || v.KeyRef != "" {
		t.Errorf("destroyed version names provider %q, key ref %q", v.ProviderID, v.KeyRef)
	}
}

// TestEmbeddedDEK_RewrapKey replaces a key version's wrapping in process,
// directly and through the generic Request path.
func TestEmbeddedDEK_RewrapKey(t *testing.T) {
	tr := newDEKTransport(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("card")})
	if err != nil {
		t.Fatal(err)
	}
	var nre *transport.NilRequestError
	if err := second(tr.TenantDEKRewrapKey(ctx, nil)); !errors.As(err, &nre) {
		t.Errorf("rewrap key(nil): %v, want NilRequestError", err)
	}
	if err := second(tr.TenantDEKRewrapKey(ctx, &transport.TenantDEKRewrapKeyRequest{TenantID: "globex", Version: 1})); !errors.Is(err, dek.ErrCrossTenant) {
		t.Errorf("cross-tenant rewrap key: %v, want dek.ErrCrossTenant", err)
	}
	req := &transport.TenantDEKRewrapKeyRequest{Version: 1}
	if st, err := tr.TenantDEKRewrapKey(ctx, req); err != nil || st.TenantID != "acme" || st.CurrentVersion != 1 {
		t.Fatalf("TenantDEKRewrapKey = %+v, %v; want acme's keyring at version 1", st, err)
	}
	var st *transport.TenantDEKStatusResponse
	if err := tr.Request(ctx, "TenantDEKRewrapKey", req, &st); err != nil || st == nil || st.CurrentVersion != 1 {
		t.Fatalf("Request(TenantDEKRewrapKey) = %+v, %v; want version 1", st, err)
	}
	dec, err := tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext})
	if err != nil || string(dec.Plaintext) != "card" {
		t.Fatalf("decrypt after the rewrap = %+v, %v; want the sealed value", dec, err)
	}
}

func second[T any](_ T, err error) error { return err }

func TestEmbeddedDEK_NilServiceNilRequestAndClosed(t *testing.T) {
	ctx := context.Background()
	unwired := newExtTransport(t)
	var nse *NilServiceError
	if _, err := unwired.TenantDEKStatus(ctx, &transport.TenantDEKRequest{}); !errors.As(err, &nse) {
		t.Errorf("unwired: %v", err)
	}

	tr := newDEKTransport(t)
	checks := map[string]error{}
	_, checks["status"] = tr.TenantDEKStatus(ctx, nil)
	_, checks["rotate"] = tr.TenantDEKRotate(ctx, nil)
	_, checks["retire"] = tr.TenantDEKRetire(ctx, nil)
	_, checks["encrypt"] = tr.TenantDEKEncrypt(ctx, nil)
	_, checks["decrypt"] = tr.TenantDEKDecrypt(ctx, nil)
	_, checks["rewrap"] = tr.TenantDEKRewrap(ctx, nil)
	for op, err := range checks {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil): %v", op, err)
		}
	}

	_ = tr.Close()
	var ce *transport.ClosedError
	if _, err := tr.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{}); !errors.As(err, &ce) {
		t.Errorf("after close: %v", err)
	}
}

func TestEmbeddedDEK_GenericRequestDispatch(t *testing.T) {
	tr := newDEKTransport(t)
	ctx := context.Background()
	var enc *transport.TenantDEKEncryptResponse
	if err := tr.Request(ctx, "TenantDEKEncrypt", &transport.TenantDEKEncryptRequest{Plaintext: []byte("x")}, &enc); err != nil || enc == nil || enc.Version != 1 {
		t.Fatalf("Request(TenantDEKEncrypt) = %+v, %v", enc, err)
	}
	var st *transport.TenantDEKStatusResponse
	if err := tr.Request(ctx, "TenantDEKStatus", &transport.TenantDEKRequest{}, &st); err != nil || st.CurrentVersion != 1 {
		t.Fatalf("Request(TenantDEKStatus) = %+v, %v", st, err)
	}
	var inv *InvalidRequestError
	if err := tr.Request(ctx, "TenantDEKRewrap", 5, nil); !errors.As(err, &inv) {
		t.Fatalf("bad request type: %v", err)
	}
	if err := tr.Request(ctx, "TenantDEKRetire", &transport.TenantDEKRetireRequest{Version: 1}, nil); !errors.Is(err, dek.ErrRetireCurrentVersion) {
		t.Fatalf("dispatch error passthrough: %v", err)
	}
}
