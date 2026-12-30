// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package mcp

import (
	"bytes"
	"context"
	"errors"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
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

// connectDEKInProcess connects the SDK to the REAL MCP server tools over the
// production keyring service.
func connectDEKInProcess(t *testing.T) *Transport {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	srv := mcpapi.NewServer(newMockKVService(), newMockAdminService(), ":0", mcpapi.WithDEKService(svc))
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func TestDEK_RoundTripThroughTheServerTools(t *testing.T) {
	tr := connectDEKInProcess(t)
	ctx := context.Background()
	aad := []byte("tenant/path/v1")

	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), AAD: aad})
	if err != nil || enc.Version != 1 {
		t.Fatalf("encrypt = %+v, %v", enc, err)
	}
	st, err := tr.TenantDEKRotate(ctx, &transport.TenantDEKRequest{})
	if err != nil || st.CurrentVersion != 2 {
		t.Fatalf("rotate = %+v, %v", st, err)
	}
	rw, err := tr.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{Ciphertext: enc.Ciphertext, AAD: aad})
	if err != nil || rw.FromVersion != 1 || rw.ToVersion != 2 {
		t.Fatalf("rewrap = %+v, %v", rw, err)
	}
	if st, err = tr.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1}); err != nil || st.Versions[0].RetiredAt == nil {
		t.Fatalf("retire = %+v, %v", st, err)
	}
	dec, err := tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: rw.Ciphertext, AAD: aad})
	if err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) || dec.Version != 2 {
		t.Fatalf("decrypt = %+v, %v", dec, err)
	}
	if st, err = tr.TenantDEKStatus(ctx, &transport.TenantDEKRequest{}); err != nil || len(st.Versions) != 2 {
		t.Fatalf("status = %+v, %v", st, err)
	}
}

// TestDEK_NamedKeyLifecycle drives one named key through its
// whole life; the default keyring beside it is untouched.
func TestDEK_NamedKeyLifecycle(t *testing.T) {
	tr := connectDEKInProcess(t)
	ctx := context.Background()
	key := &transport.TenantDEKKeyRequest{KeyName: "billing"}
	named := &transport.TenantDEKRequest{KeyName: "billing"}

	created, err := tr.TenantDEKCreateKey(ctx, key)
	if err != nil || created.Name != "billing" || created.CurrentVersion != 1 {
		t.Fatalf("create = %+v, %v", created, err)
	}
	if st, err := tr.TenantDEKRotate(ctx, named); err != nil || st.KeyName != "billing" || st.CurrentVersion != 2 {
		t.Fatalf("rotate = %+v, %v", st, err)
	}
	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{KeyName: "billing", Plaintext: []byte("s3cret")})
	if err != nil || enc.Version != 2 {
		t.Fatalf("encrypt = %+v, %v; want version 2 of the named key", enc, err)
	}
	open := &transport.TenantDEKDecryptRequest{KeyName: "billing", Ciphertext: enc.Ciphertext}
	if dec, err := tr.TenantDEKDecrypt(ctx, open); err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) {
		t.Fatalf("decrypt = %+v, %v", dec, err)
	}
	rewrap := &transport.TenantDEKRewrapKeyRequest{KeyName: "billing", Version: 1}
	if st, err := tr.TenantDEKRewrapKey(ctx, rewrap); err != nil || st.KeyName != "billing" || st.CurrentVersion != 2 {
		t.Fatalf("rewrap key = %+v, %v", st, err)
	}
	if _, err := tr.TenantDEKRewrapKey(ctx, &transport.TenantDEKRewrapKeyRequest{KeyName: "billing", Version: 9}); err == nil {
		t.Fatal("a version the key does not have was rewrapped")
	}
	if dec, err := tr.TenantDEKDecrypt(ctx, open); err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) {
		t.Fatalf("decrypt after rewrap key = %+v, %v", dec, err)
	}
	if st, err := tr.TenantDEKDisableKey(ctx, key); err != nil || st.KeyName != "billing" || st.DisabledAt == nil {
		t.Fatalf("disable = %+v, %v", st, err)
	}
	if _, err := tr.TenantDEKDecrypt(ctx, open); err == nil {
		t.Fatal("a disabled key decrypted")
	}
	if st, err := tr.TenantDEKDestroyKey(ctx, key); err != nil || st.DestroyedAt == nil {
		t.Fatalf("destroy = %+v, %v", st, err)
	}
	if st, err := tr.TenantDEKStatus(ctx, named); err != nil || st.KeyName != "billing" || st.DestroyedAt == nil {
		t.Fatalf("status = %+v, %v; want the tombstone", st, err)
	}
	list, err := tr.TenantDEKListKeys(ctx, &transport.TenantDEKRequest{})
	if err != nil || len(list.Keys) != 1 || list.Keys[0].Name != "billing" || list.Keys[0].DestroyedAt == nil {
		t.Fatalf("list = %+v, %v", list, err)
	}
	if enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("x")}); err != nil || enc.Version != 1 {
		t.Fatalf("default keyring encrypt = %+v, %v", enc, err)
	}
}

// TestDEK_RefusalsReachTheClient: the server's refusals arrive as errors.
func TestDEK_RefusalsReachTheClient(t *testing.T) {
	tr := connectDEKInProcess(t)
	ctx := context.Background()
	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("x"), AAD: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext, AAD: []byte("b")}); err == nil {
		t.Error("a mismatched AAD must fail")
	}
	if _, err := tr.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1}); err == nil {
		t.Error("retiring the current version must fail")
	}
	if _, err := tr.TenantDEKStatus(ctx, &transport.TenantDEKRequest{TenantID: "another"}); err == nil {
		t.Error("a cross-tenant request must fail")
	}
}

func TestDEK_NilRequests(t *testing.T) {
	tr := connectDEKInProcess(t)
	ctx := context.Background()
	checks := map[string]error{}
	_, checks["status"] = tr.TenantDEKStatus(ctx, nil)
	_, checks["rotate"] = tr.TenantDEKRotate(ctx, nil)
	_, checks["retire"] = tr.TenantDEKRetire(ctx, nil)
	_, checks["encrypt"] = tr.TenantDEKEncrypt(ctx, nil)
	_, checks["decrypt"] = tr.TenantDEKDecrypt(ctx, nil)
	_, checks["rewrap"] = tr.TenantDEKRewrap(ctx, nil)
	_, checks["create"] = tr.TenantDEKCreateKey(ctx, nil)
	_, checks["list"] = tr.TenantDEKListKeys(ctx, nil)
	_, checks["disable"] = tr.TenantDEKDisableKey(ctx, nil)
	_, checks["destroy"] = tr.TenantDEKDestroyKey(ctx, nil)
	_, checks["rewrap key"] = tr.TenantDEKRewrapKey(ctx, nil)
	for op, err := range checks {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil): err = %v, want *transport.NilRequestError", op, err)
		}
	}
}
