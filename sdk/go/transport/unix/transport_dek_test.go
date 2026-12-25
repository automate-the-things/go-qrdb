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

package unix

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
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
type dekStores map[string]*kvstoretest.GuardedMemoryStore

func (d dekStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	s, ok := d[tenantID]
	if !ok {
		s = kvstoretest.NewGuardedMemoryStore()
		d[tenantID] = s
	}
	return s, nil
}

// connectDEKTransport starts the REAL Unix server over the production
// keyring service and connects the SDK client to it.
func connectDEKTransport(t *testing.T) *Transport {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	socketPath := tempSocketPath(t)
	srv := unixserver.NewServer(newMockKVService(), newMockAdminService(), socketPath,
		unixserver.WithDEKService(svc),
		unixserver.WithTLS(testUnixServerTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("start Unix server: %v", err)
	}
	t.Cleanup(func() { srv.Stop() })
	tr, err := New(transport.WithAddress(socketPath), testClientTLSOption())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func TestTransportDEK_LifecycleOverTheSocket(t *testing.T) {
	tr := connectDEKTransport(t)
	ctx := context.Background()
	aad := []byte("path=db/password|v=1")

	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), AAD: aad})
	if err != nil || enc.Version != 1 {
		t.Fatalf("encrypt = %+v, %v", enc, err)
	}
	if _, err := tr.TenantDEKRotate(ctx, &transport.TenantDEKRequest{}); err != nil {
		t.Fatal(err)
	}
	rw, err := tr.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{Ciphertext: enc.Ciphertext, AAD: aad})
	if err != nil || rw.ToVersion != 2 {
		t.Fatalf("rewrap = %+v, %v", rw, err)
	}
	if _, err := tr.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1}); err != nil {
		t.Fatal(err)
	}
	dec, err := tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: rw.Ciphertext, AAD: aad})
	if err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) {
		t.Fatalf("decrypt = %+v, %v", dec, err)
	}
	st, err := tr.TenantDEKStatus(ctx, &transport.TenantDEKRequest{})
	if err != nil || st.CurrentVersion != 2 || st.Versions[0].RetiredAt == nil {
		t.Fatalf("status = %+v, %v", st, err)
	}
}

// TestTransportDEK_NamedKeyLifecycle drives one named key through its
// whole life; the default keyring beside it is untouched.
func TestTransportDEK_NamedKeyLifecycle(t *testing.T) {
	tr := connectDEKTransport(t)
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

func TestTransportDEK_CrossTenantIsPermissionDenied(t *testing.T) {
	tr := connectDEKTransport(t)
	_, err := tr.TenantDEKEncrypt(context.Background(), &transport.TenantDEKEncryptRequest{TenantID: "globex", Plaintext: []byte("x")})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.StatusCode != int(codes.PermissionDenied) {
		t.Fatalf("err = %v, want PermissionDenied", err)
	}
	if _, err := tr.TenantDEKStatus(context.Background(), nil); err == nil {
		t.Fatal("a nil request must fail")
	}
}
