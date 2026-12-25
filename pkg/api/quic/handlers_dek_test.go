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

package quic

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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

func newDEKServer(t *testing.T) *Server {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithDEKService(svc))
}

// dekFrame serves one dek.* frame through the registered handler.
func dekFrame(t *testing.T, s *Server, method string, in, out proto.Message) error {
	t.Helper()
	h, ok := s.handlers[method]
	if !ok {
		t.Fatalf("%s is not registered", method)
	}
	payload, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := h(tenant.WithTenantID(context.Background(), "acme"), payload)
	if err != nil {
		return err
	}
	if err := proto.Unmarshal(reply, out); err != nil {
		t.Fatalf("unmarshal %s reply: %v", method, err)
	}
	return nil
}

func TestHandleDEK_FramesRoundTrip(t *testing.T) {
	s := newDEKServer(t)
	aad := []byte("a")
	var enc pb.TenantDEKEncryptResponse
	if err := dekFrame(t, s, "dek.Encrypt", &pb.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), Aad: aad}, &enc); err != nil {
		t.Fatal(err)
	}
	var st pb.TenantDEKStatusResponse
	if err := dekFrame(t, s, "dek.Rotate", &pb.TenantDEKRequest{}, &st); err != nil || st.GetCurrentVersion() != 2 {
		t.Fatalf("rotate = %v, %v", &st, err)
	}
	var rw pb.TenantDEKRewrapResponse
	if err := dekFrame(t, s, "dek.Rewrap", &pb.TenantDEKRewrapRequest{Ciphertext: enc.GetCiphertext(), Aad: aad}, &rw); err != nil || rw.GetToVersion() != 2 {
		t.Fatalf("rewrap = %v, %v", &rw, err)
	}
	if err := dekFrame(t, s, "dek.Retire", &pb.TenantDEKRetireRequest{Version: 1}, &st); err != nil || st.GetVersions()[0].GetRetiredAtUnix() == 0 {
		t.Fatalf("retire = %v, %v", &st, err)
	}
	var dec pb.TenantDEKDecryptResponse
	if err := dekFrame(t, s, "dek.Decrypt", &pb.TenantDEKDecryptRequest{Ciphertext: rw.GetCiphertext(), Aad: aad}, &dec); err != nil || !bytes.Equal(dec.GetPlaintext(), []byte("s3cret")) {
		t.Fatalf("decrypt = %v, %v", &dec, err)
	}
	if err := dekFrame(t, s, "dek.Status", &pb.TenantDEKRequest{}, &st); err != nil || st.GetTenantId() != "acme" {
		t.Fatalf("status = %v, %v", &st, err)
	}
}

// TestHandleDEK_ErrorsMapToTheSharedStatuses checks the wire statuses QUIC
// answers for keyring refusals.
func TestHandleDEK_ErrorsMapToTheSharedStatuses(t *testing.T) {
	s := newDEKServer(t)
	var st pb.TenantDEKStatusResponse
	err := dekFrame(t, s, "dek.Status", &pb.TenantDEKRequest{TenantId: "globex"}, &st)
	if code, _ := mapServiceError(err); code != wire.StatusPermissionDenied {
		t.Errorf("cross tenant: status %d, want PermissionDenied", code)
	}
	if err := dekFrame(t, s, "dek.Rotate", &pb.TenantDEKRequest{}, &st); err != nil {
		t.Fatal(err)
	}
	err = dekFrame(t, s, "dek.Retire", &pb.TenantDEKRetireRequest{Version: 1}, &st)
	if code, _ := mapServiceError(err); code != wire.StatusFailedPrecondition {
		t.Errorf("retire current: status %d, want FailedPrecondition", code)
	}
	var dec pb.TenantDEKDecryptResponse
	err = dekFrame(t, s, "dek.Decrypt", &pb.TenantDEKDecryptRequest{Ciphertext: []byte("junk")}, &dec)
	if code, _ := mapServiceError(err); code != wire.StatusInvalidArgument {
		t.Errorf("malformed: status %d, want InvalidArgument", code)
	}
}

func TestHandleDEK_UndecodableFramesAreInvalidArgument(t *testing.T) {
	s := newDEKServer(t)
	for _, method := range []string{"dek.Status", "dek.Rotate", "dek.Retire", "dek.Encrypt", "dek.Decrypt", "dek.Rewrap"} {
		_, err := s.handlers[method](context.Background(), []byte{0xff, 0xff, 0xff})
		if code, _ := mapServiceError(err); code != wire.StatusInvalidArgument {
			t.Errorf("%s: status %d, want InvalidArgument", method, code)
		}
	}
}

// noBytesField reports the first bytes field of md or a message it nests:
// a named-key reply carries names and metadata only.
func noBytesField(md protoreflect.MessageDescriptor) string {
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		switch f.Kind() {
		case protoreflect.BytesKind:
			return string(md.FullName()) + "." + string(f.Name())
		case protoreflect.MessageKind:
			if got := noBytesField(f.Message()); got != "" {
				return got
			}
		}
	}
	return ""
}

func TestQUICDEKCreateKeyAndListKeys(t *testing.T) {
	s := newDEKServer(t)

	var key pb.TenantDEKKey
	if err := dekFrame(t, s, "dek.CreateKey", &pb.TenantDEKKeyRequest{KeyName: "payments"}, &key); err != nil {
		t.Fatal(err)
	}
	if key.GetName() != "payments" || key.GetTenantId() != "acme" || key.GetCurrentVersion() != 1 ||
		key.GetCreatedAtUnix() == 0 || key.GetProviderId() != keywrap.SoftwareProviderID || key.GetKeyRef() == "" {
		t.Fatalf("dek.CreateKey = %v, want acme/payments at version 1", &key)
	}
	if err := dekFrame(t, s, "dek.CreateKey", &pb.TenantDEKKeyRequest{TenantId: "acme", KeyName: "audit"}, &key); err != nil {
		t.Fatal(err)
	}
	var list pb.TenantDEKListKeysResponse
	if err := dekFrame(t, s, "dek.ListKeys", &pb.TenantDEKRequest{}, &list); err != nil {
		t.Fatal(err)
	}
	if ks := list.GetKeys(); len(ks) != 2 || ks[0].GetName() != "audit" || ks[1].GetName() != "payments" {
		t.Fatalf("dek.ListKeys = %v, want [audit payments]", ks)
	}
	for _, m := range []proto.Message{&key, &list} {
		if f := noBytesField(m.ProtoReflect().Descriptor()); f != "" {
			t.Errorf("%s is a bytes field: a named-key reply must not be able to carry key material", f)
		}
	}

	// Refusals carry their class.
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithDEKService(plainSvc))
	cases := []struct {
		name   string
		srv    *Server
		method string
		in     proto.Message
		want   uint16
	}{
		{"taken name", s, "dek.CreateKey", &pb.TenantDEKKeyRequest{KeyName: "payments"}, wire.StatusAlreadyExists},
		{"invalid name", s, "dek.CreateKey", &pb.TenantDEKKeyRequest{KeyName: "../x"}, wire.StatusInvalidArgument},
		{"cross tenant create", s, "dek.CreateKey", &pb.TenantDEKKeyRequest{TenantId: "globex", KeyName: "x"}, wire.StatusPermissionDenied},
		{"cross tenant list", s, "dek.ListKeys", &pb.TenantDEKRequest{TenantId: "globex"}, wire.StatusPermissionDenied},
		{"unsupported create", plain, "dek.CreateKey", &pb.TenantDEKKeyRequest{KeyName: "x"}, wire.StatusUnimplemented},
		{"unsupported list", plain, "dek.ListKeys", &pb.TenantDEKRequest{}, wire.StatusUnimplemented},
	}
	for _, c := range cases {
		err := dekFrame(t, c.srv, c.method, c.in, &pb.TenantDEKListKeysResponse{})
		if code, _ := mapServiceError(err); code != c.want {
			t.Errorf("%s: status %d (%v), want %d", c.name, code, err, c.want)
		}
	}
	for _, method := range []string{"dek.CreateKey", "dek.ListKeys"} {
		_, err := s.handlers[method](context.Background(), []byte{0xff, 0xff, 0xff})
		if code, _ := mapServiceError(err); code != wire.StatusInvalidArgument {
			t.Errorf("%s undecodable: status %d, want InvalidArgument", method, code)
		}
	}

	// Each method declares its own permission; Operator lacks dek:create.
	for method, want := range map[string]permission.Permission{"dek.CreateKey": permission.DEKCreate, "dek.ListKeys": permission.DEKList} {
		if got, ok := s.methodPerms.Lookup(method); !ok || got != want {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, want)
		}
	}
	if permission.HasRoleGrant(permission.RoleOperator, permission.DEKCreate) {
		t.Error("Operator holds dek:create")
	}
}

// TestQUICDEKDisableKeyAndDestroyKey disables and destroys a named key over
// frames: encrypt and decrypt under it are refused as FailedPrecondition, the
// destroyed key's status names no provider or key reference, the refusals
// keep their statuses, and each method carries its own Admin-only permission.
func TestQUICDEKDisableKeyAndDestroyKey(t *testing.T) {
	s := newDEKServer(t)
	name := &pb.TenantDEKKeyRequest{KeyName: "payments"}
	if err := dekFrame(t, s, "dek.CreateKey", name, &pb.TenantDEKKey{}); err != nil {
		t.Fatal(err)
	}
	var enc pb.TenantDEKEncryptResponse
	if err := dekFrame(t, s, "dek.Encrypt", &pb.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card")}, &enc); err != nil {
		t.Fatal(err)
	}

	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithDEKService(plainSvc))
	for method, perm := range map[string]permission.Permission{"dek.DisableKey": permission.DEKDisable, "dek.DestroyKey": permission.DEKDestroy} {
		for refusal, c := range map[string]struct {
			srv  *Server
			in   proto.Message
			want uint16
		}{
			"unknown name": {s, &pb.TenantDEKKeyRequest{KeyName: "nope"}, wire.StatusNotFound},
			"empty name":   {s, &pb.TenantDEKKeyRequest{}, wire.StatusInvalidArgument},
			"invalid name": {s, &pb.TenantDEKKeyRequest{KeyName: "../x"}, wire.StatusInvalidArgument},
			"cross tenant": {s, &pb.TenantDEKKeyRequest{TenantId: "globex", KeyName: "payments"}, wire.StatusPermissionDenied},
			"unsupported":  {plain, &pb.TenantDEKKeyRequest{KeyName: "x"}, wire.StatusUnimplemented},
		} {
			err := dekFrame(t, c.srv, method, c.in, &pb.TenantDEKStatusResponse{})
			if code, _ := mapServiceError(err); code != c.want {
				t.Errorf("%s %s: status %d (%v), want %d", method, refusal, code, err, c.want)
			}
		}
		_, err := s.handlers[method](context.Background(), []byte{0xff, 0xff, 0xff})
		if code, _ := mapServiceError(err); code != wire.StatusInvalidArgument {
			t.Errorf("%s undecodable: status %d, want InvalidArgument", method, code)
		}
		if got, ok := s.methodPerms.Lookup(method); !ok || got != perm {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, perm)
		}
		if permission.HasRoleGrant(permission.RoleOperator, perm) || !permission.HasRoleGrant(permission.RoleAdmin, perm) {
			t.Errorf("%s must be held by Admin and not Operator", perm)
		}
	}

	// refused asserts a verb under the key answers FailedPrecondition.
	refused := func(state, method string, in proto.Message) {
		t.Helper()
		err := dekFrame(t, s, method, in, &pb.TenantDEKStatusResponse{})
		if code, _ := mapServiceError(err); code != wire.StatusFailedPrecondition {
			t.Errorf("%s under a %s key: status %d (%v), want FailedPrecondition", method, state, code, err)
		}
	}
	encrypt := &pb.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("x")}
	decrypt := &pb.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: enc.GetCiphertext()}

	// The refused calls above changed nothing: the key is first disabled here.
	var st pb.TenantDEKStatusResponse
	if err := dekFrame(t, s, "dek.Status", &pb.TenantDEKRequest{KeyName: "payments"}, &st); err != nil || st.GetDisabledAtUnix() != 0 ||
		len(st.GetVersions()) != 1 || st.GetVersions()[0].GetProviderId() == "" || st.GetVersions()[0].GetKeyRef() == "" {
		t.Fatalf("dek.Status before disable = %v, %v; want an enabled key naming its provider and key ref", &st, err)
	}
	if err := dekFrame(t, s, "dek.DisableKey", name, &st); err != nil {
		t.Fatal(err)
	}
	if st.GetTenantId() != "acme" || st.GetKeyName() != "payments" || st.GetDisabledAtUnix() == 0 || st.GetDestroyedAtUnix() != 0 {
		t.Fatalf("dek.DisableKey = %v, want acme/payments disabled and not destroyed", &st)
	}
	refused("disabled", "dek.Encrypt", encrypt)
	refused("disabled", "dek.Decrypt", decrypt)

	var reply, read pb.TenantDEKStatusResponse
	if err := dekFrame(t, s, "dek.DestroyKey", name, &reply); err != nil {
		t.Fatal(err)
	}
	if err := dekFrame(t, s, "dek.Status", &pb.TenantDEKRequest{KeyName: "payments"}, &read); err != nil {
		t.Fatal(err)
	}
	for from, st := range map[string]*pb.TenantDEKStatusResponse{"destroy": &reply, "status": &read} {
		if st.GetKeyName() != "payments" || st.GetDestroyedAtUnix() == 0 || len(st.GetVersions()) != 1 {
			t.Fatalf("%s reply = %v, want the payments tombstone", from, st)
		}
		for _, v := range st.GetVersions() {
			if v.GetProviderId() != "" || v.GetKeyRef() != "" {
				t.Errorf("%s reply: destroyed version %d names provider %q, key ref %q", from, v.GetVersion(), v.GetProviderId(), v.GetKeyRef())
			}
		}
	}
	refused("destroyed", "dek.Decrypt", decrypt)
	refused("destroyed", "dek.DisableKey", name)
}

// TestQUICDEKRewrapKey replaces the wrapping of a key version over a frame:
// the key's ciphertexts still decrypt, the refusals keep their statuses and
// the method has its own Admin-only permission.
func TestQUICDEKRewrapKey(t *testing.T) {
	const method = "dek.RewrapKey"
	s := newDEKServer(t)
	if err := dekFrame(t, s, "dek.CreateKey", &pb.TenantDEKKeyRequest{KeyName: "payments"}, &pb.TenantDEKKey{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "payments"} {
		var enc pb.TenantDEKEncryptResponse
		if err := dekFrame(t, s, "dek.Encrypt", &pb.TenantDEKEncryptRequest{KeyName: name, Plaintext: []byte("card")}, &enc); err != nil {
			t.Fatal(err)
		}
		var st pb.TenantDEKStatusResponse
		if err := dekFrame(t, s, method, &pb.TenantDEKRewrapKeyRequest{KeyName: name, Version: 1}, &st); err != nil ||
			st.GetTenantId() != "acme" || st.GetKeyName() != name || st.GetCurrentVersion() != 1 {
			t.Fatalf("%s(%q) = %v, %v; want acme's key at version 1", method, name, &st, err)
		}
		var dec pb.TenantDEKDecryptResponse
		if err := dekFrame(t, s, "dek.Decrypt", &pb.TenantDEKDecryptRequest{KeyName: name, Ciphertext: enc.GetCiphertext()}, &dec); err != nil ||
			!bytes.Equal(dec.GetPlaintext(), []byte("card")) {
			t.Fatalf("decrypt under %q after the rewrap = %v, %v; want the sealed value", name, &dec, err)
		}
	}

	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithDEKService(plainSvc))
	for refusal, c := range map[string]struct {
		srv  *Server
		in   *pb.TenantDEKRewrapKeyRequest
		want uint16
	}{
		"unknown name":    {s, &pb.TenantDEKRewrapKeyRequest{KeyName: "nope", Version: 1}, wire.StatusNotFound},
		"unknown version": {s, &pb.TenantDEKRewrapKeyRequest{KeyName: "payments", Version: 9}, wire.StatusNotFound},
		"no version":      {s, &pb.TenantDEKRewrapKeyRequest{KeyName: "payments"}, wire.StatusInvalidArgument},
		"cross tenant":    {s, &pb.TenantDEKRewrapKeyRequest{TenantId: "globex", Version: 1}, wire.StatusPermissionDenied},
		"unsupported":     {plain, &pb.TenantDEKRewrapKeyRequest{Version: 1}, wire.StatusUnimplemented},
	} {
		err := dekFrame(t, c.srv, method, c.in, &pb.TenantDEKStatusResponse{})
		if code, _ := mapServiceError(err); code != c.want {
			t.Errorf("%s: status %d (%v), want %d", refusal, code, err, c.want)
		}
	}
	_, err = s.handlers[method](context.Background(), []byte{0xff, 0xff, 0xff})
	if code, _ := mapServiceError(err); code != wire.StatusInvalidArgument {
		t.Errorf("undecodable: status %d, want InvalidArgument", code)
	}
	if got, ok := s.methodPerms.Lookup(method); !ok || got != permission.DEKRewrapKey {
		t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, permission.DEKRewrapKey)
	}
}

// TestQUICDEK_StatusRotateEncryptDecryptByKeyName drives the four existing
// keyring methods with key_name set: each acts on that named key and leaves
// the default keyring alone, the status reply names the key, and the
// refusals keep their statuses.
func TestQUICDEK_StatusRotateEncryptDecryptByKeyName(t *testing.T) {
	s := newDEKServer(t)
	if err := dekFrame(t, s, "dek.CreateKey", &pb.TenantDEKKeyRequest{KeyName: "payments"}, &pb.TenantDEKKey{}); err != nil {
		t.Fatal(err)
	}

	var st pb.TenantDEKStatusResponse
	if err := dekFrame(t, s, "dek.Status", &pb.TenantDEKRequest{KeyName: "payments"}, &st); err != nil {
		t.Fatal(err)
	}
	if st.GetKeyName() != "payments" || st.GetTenantId() != "acme" || st.GetCurrentVersion() != 1 ||
		st.GetDisabledAtUnix() != 0 || st.GetDestroyedAtUnix() != 0 {
		t.Fatalf("dek.Status(payments) = %v, want acme/payments at version 1", &st)
	}
	if err := dekFrame(t, s, "dek.Rotate", &pb.TenantDEKRequest{KeyName: "payments"}, &st); err != nil || st.GetCurrentVersion() != 2 || st.GetKeyName() != "payments" {
		t.Fatalf("dek.Rotate(payments) = %v, %v; want payments at version 2", &st, err)
	}
	var def pb.TenantDEKStatusResponse
	if err := dekFrame(t, s, "dek.Status", &pb.TenantDEKRequest{}, &def); err != nil || def.GetKeyName() != "" || def.GetCurrentVersion() != 0 {
		t.Fatalf("default dek.Status after a named rotate = %v, %v; want the unmade default keyring", &def, err)
	}

	var enc pb.TenantDEKEncryptResponse
	if err := dekFrame(t, s, "dek.Encrypt", &pb.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card"), Aad: []byte("a")}, &enc); err != nil || enc.GetVersion() != 2 {
		t.Fatalf("named dek.Encrypt = %v, %v; want version 2", &enc, err)
	}
	var dec pb.TenantDEKDecryptResponse
	if err := dekFrame(t, s, "dek.Decrypt", &pb.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: enc.GetCiphertext(), Aad: []byte("a")}, &dec); err != nil ||
		!bytes.Equal(dec.GetPlaintext(), []byte("card")) || dec.GetVersion() != 2 {
		t.Fatalf("named dek.Decrypt = %v, %v; want card at version 2", &dec, err)
	}
	if f := noBytesField((&pb.TenantDEKStatusResponse{}).ProtoReflect().Descriptor()); f != "" {
		t.Errorf("%s is a bytes field: a status reply must not be able to carry key material", f)
	}

	cases := []struct {
		name, method string
		in           proto.Message
		want         uint16
	}{
		{"default decrypt of a named ciphertext", "dek.Decrypt", &pb.TenantDEKDecryptRequest{Ciphertext: enc.GetCiphertext(), Aad: []byte("a")}, wire.StatusInvalidArgument},
		{"unknown status", "dek.Status", &pb.TenantDEKRequest{KeyName: "nope"}, wire.StatusNotFound},
		{"unknown rotate", "dek.Rotate", &pb.TenantDEKRequest{KeyName: "nope"}, wire.StatusNotFound},
		{"unknown encrypt", "dek.Encrypt", &pb.TenantDEKEncryptRequest{KeyName: "nope", Plaintext: []byte("x")}, wire.StatusNotFound},
		{"unknown decrypt", "dek.Decrypt", &pb.TenantDEKDecryptRequest{KeyName: "nope", Ciphertext: enc.GetCiphertext()}, wire.StatusNotFound},
		{"invalid name", "dek.Status", &pb.TenantDEKRequest{KeyName: "a/b"}, wire.StatusInvalidArgument},
		{"cross tenant status", "dek.Status", &pb.TenantDEKRequest{TenantId: "globex", KeyName: "payments"}, wire.StatusPermissionDenied},
		{"cross tenant decrypt", "dek.Decrypt", &pb.TenantDEKDecryptRequest{TenantId: "globex", KeyName: "payments", Ciphertext: enc.GetCiphertext()}, wire.StatusPermissionDenied},
	}
	for _, c := range cases {
		err := dekFrame(t, s, c.method, c.in, &pb.TenantDEKStatusResponse{})
		if code, _ := mapServiceError(err); code != c.want {
			t.Errorf("%s: status %d (%v), want %d", c.name, code, err, c.want)
		}
	}

	// A key name does not change which permission a method needs.
	for method, want := range map[string]permission.Permission{
		"dek.Status": permission.DEKStatus, "dek.Rotate": permission.DEKRotate,
		"dek.Encrypt": permission.DEKEncrypt, "dek.Decrypt": permission.DEKDecrypt,
	} {
		if got, ok := s.methodPerms.Lookup(method); !ok || got != want {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, want)
		}
	}
}
