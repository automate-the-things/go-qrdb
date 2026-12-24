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

package grpc

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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

func newDEKServiceServer(t *testing.T) *qrdbServiceServer {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	return &qrdbServiceServer{dekSvc: svc}
}

func TestTenantDEKRPCsRoundTrip(t *testing.T) {
	s := newDEKServiceServer(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	aad := []byte("acme/secret/v1")

	enc, err := s.TenantDEKEncrypt(ctx, &pb.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), Aad: aad})
	if err != nil || enc.GetVersion() != 1 {
		t.Fatalf("encrypt = %v, %v", enc, err)
	}
	st, err := s.TenantDEKRotate(ctx, &pb.TenantDEKRequest{})
	if err != nil || st.GetCurrentVersion() != 2 || st.GetTenantId() != "acme" {
		t.Fatalf("rotate = %v, %v", st, err)
	}
	rw, err := s.TenantDEKRewrap(ctx, &pb.TenantDEKRewrapRequest{Ciphertext: enc.GetCiphertext(), Aad: aad})
	if err != nil || rw.GetFromVersion() != 1 || rw.GetToVersion() != 2 {
		t.Fatalf("rewrap = %v, %v", rw, err)
	}
	st, err = s.TenantDEKRetire(ctx, &pb.TenantDEKRetireRequest{Version: 1})
	if err != nil || st.GetVersions()[0].GetRetiredAtUnix() == 0 || st.GetVersions()[1].GetRetiredAtUnix() != 0 {
		t.Fatalf("retire = %v, %v", st, err)
	}
	dec, err := s.TenantDEKDecrypt(ctx, &pb.TenantDEKDecryptRequest{Ciphertext: rw.GetCiphertext(), Aad: aad})
	if err != nil || !bytes.Equal(dec.GetPlaintext(), []byte("s3cret")) || dec.GetVersion() != 2 {
		t.Fatalf("decrypt = %v, %v", dec, err)
	}
	if st, err = s.TenantDEKStatus(ctx, &pb.TenantDEKRequest{TenantId: "acme"}); err != nil || len(st.GetVersions()) != 2 {
		t.Fatalf("status = %v, %v", st, err)
	}
}

func TestTenantDEKRPCsMapRefusals(t *testing.T) {
	s := newDEKServiceServer(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	enc, err := s.TenantDEKEncrypt(ctx, &pb.TenantDEKEncryptRequest{Plaintext: []byte("x"), Aad: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		err  error
		want codes.Code
	}{
		"cross tenant":    {second(s.TenantDEKStatus(ctx, &pb.TenantDEKRequest{TenantId: "globex"})), codes.PermissionDenied},
		"aad mismatch":    {second(s.TenantDEKDecrypt(ctx, &pb.TenantDEKDecryptRequest{Ciphertext: enc.GetCiphertext(), Aad: []byte("b")})), codes.InvalidArgument},
		"retire current":  {second(s.TenantDEKRetire(ctx, &pb.TenantDEKRetireRequest{Version: 1})), codes.FailedPrecondition},
		"unknown version": {second(s.TenantDEKRetire(ctx, &pb.TenantDEKRetireRequest{Version: 7})), codes.NotFound},
		"malformed":       {second(s.TenantDEKRewrap(ctx, &pb.TenantDEKRewrapRequest{Ciphertext: []byte("junk")})), codes.InvalidArgument},
	}
	for name, c := range cases {
		if got := status.Code(c.err); got != c.want {
			t.Errorf("%s: code %v (%v), want %v", name, got, c.err, c.want)
		}
	}
}

func TestTenantDEKRPCsUnconfigured(t *testing.T) {
	s := &qrdbServiceServer{}
	ctx := context.Background()
	for name, err := range map[string]error{
		"status":  second(s.TenantDEKStatus(ctx, &pb.TenantDEKRequest{})),
		"rotate":  second(s.TenantDEKRotate(ctx, &pb.TenantDEKRequest{})),
		"retire":  second(s.TenantDEKRetire(ctx, &pb.TenantDEKRetireRequest{})),
		"encrypt": second(s.TenantDEKEncrypt(ctx, &pb.TenantDEKEncryptRequest{})),
		"decrypt": second(s.TenantDEKDecrypt(ctx, &pb.TenantDEKDecryptRequest{})),
		"rewrap":  second(s.TenantDEKRewrap(ctx, &pb.TenantDEKRewrapRequest{})),
	} {
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: %v, want Unimplemented", name, err)
		}
	}
}

// TestServiceErrorCodeClassifiesKeyringErrors: transports that render
// ServiceErrorCode (MCP) see the keyring's classification.
func TestServiceErrorCodeClassifiesKeyringErrors(t *testing.T) {
	if got := ServiceErrorCode(&dek.CrossTenantError{CallerTenant: "a", RequestedTenant: "b"}); got != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", got)
	}
	if got := status.Code(mapServiceError(errors.New("foreign"))); got != codes.Internal {
		t.Fatalf("foreign error code = %v, want Internal", got)
	}
}

func second[T any](_ T, err error) error { return err }

// assertNoKeyBytesField fails when m's message, or a message it nests, has a
// bytes field: a named-key response carries names and metadata only, so it
// has no field that could carry a key.
func assertNoKeyBytesField(t *testing.T, m proto.Message) {
	t.Helper()
	var walk func(md protoreflect.MessageDescriptor)
	walk = func(md protoreflect.MessageDescriptor) {
		fields := md.Fields()
		for i := 0; i < fields.Len(); i++ {
			f := fields.Get(i)
			switch f.Kind() {
			case protoreflect.BytesKind:
				t.Errorf("%s.%s is a bytes field: a named-key response must not be able to carry key material", md.FullName(), f.Name())
			case protoreflect.MessageKind:
				walk(f.Message())
			}
		}
	}
	walk(m.ProtoReflect().Descriptor())
}

func TestTenantDEKCreateKeyAndListKeys(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")

	key, err := s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	if key.GetName() != "payments" || key.GetTenantId() != "acme" || key.GetCurrentVersion() != 1 ||
		key.GetCreatedAtUnix() == 0 || key.GetProviderId() != keywrap.SoftwareProviderID || key.GetKeyRef() == "" ||
		key.GetDisabledAtUnix() != 0 || key.GetDestroyedAtUnix() != 0 {
		t.Fatalf("TenantDEKCreateKey = %v, want acme/payments at version 1 under the software KEK", key)
	}
	if _, err := s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{TenantId: "acme", KeyName: "audit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TenantDEKCreateKey(globex, &pb.TenantDEKKeyRequest{KeyName: "payments"}); err != nil {
		t.Fatalf("one name in two tenants: %v", err)
	}

	list, err := s.TenantDEKListKeys(acme, &pb.TenantDEKRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if ks := list.GetKeys(); len(ks) != 2 || ks[0].GetName() != "audit" || ks[1].GetName() != "payments" ||
		ks[0].GetTenantId() != "acme" || ks[1].GetTenantId() != "acme" {
		t.Fatalf("acme TenantDEKListKeys = %v, want acme's [audit payments]", ks)
	}
	list, err = s.TenantDEKListKeys(globex, &pb.TenantDEKRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if ks := list.GetKeys(); len(ks) != 1 || ks[0].GetName() != "payments" || ks[0].GetTenantId() != "globex" {
		t.Fatalf("globex TenantDEKListKeys = %v, want globex's [payments]", ks)
	}
	// A tenant with no named key lists none, not the default keyring.
	if _, err := s.TenantDEKEncrypt(tenant.WithTenantID(context.Background(), "initech"), &pb.TenantDEKEncryptRequest{Plaintext: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	list, err = s.TenantDEKListKeys(tenant.WithTenantID(context.Background(), "initech"), &pb.TenantDEKRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.GetKeys()) != 0 {
		t.Fatalf("TenantDEKListKeys with only the default keyring = %v, want none", list.GetKeys())
	}

	assertNoKeyBytesField(t, key)
	assertNoKeyBytesField(t, list)

	// Each RPC carries its own permission: dek:create is management (Admin
	// only), dek:list is read (Admin and Operator, like dek:status).
	for method, want := range map[string]permission.Permission{
		pb.QRDBService_TenantDEKCreateKey_FullMethodName: permission.DEKCreate,
		pb.QRDBService_TenantDEKListKeys_FullMethodName:  permission.DEKList,
	} {
		if got, ok := middleware.LookupGRPCFromDescriptor(method); !ok || got != want {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, want)
		}
	}
	if permission.HasRoleGrant(permission.RoleOperator, permission.DEKCreate) {
		t.Error("Operator holds dek:create: creating a named key is a management verb, Admin only")
	}
	if !permission.HasRoleGrant(permission.RoleAdmin, permission.DEKCreate) ||
		!permission.HasRoleGrant(permission.RoleAdmin, permission.DEKList) ||
		!permission.HasRoleGrant(permission.RoleOperator, permission.DEKList) {
		t.Error("Admin must hold dek:create and dek:list, Operator dek:list")
	}
}

// dekProviderOnly hides every method of the wrapped value but dek.Provider's:
// a composer's DEK device without named keys.
type dekProviderOnly struct{ dek.Provider }

func TestTenantDEKCreateKey_ErrorClasses(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	if _, err := s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"}); err != nil {
		t.Fatal(err)
	}

	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(dekProviderOnly{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := &qrdbServiceServer{dekSvc: plainSvc}
	unconfigured := &qrdbServiceServer{}

	cases := map[string]struct {
		err  error
		want codes.Code
	}{
		"taken name":          {second(s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"})), codes.AlreadyExists},
		"empty name":          {second(s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{})), codes.InvalidArgument},
		"invalid name":        {second(s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "../x"})), codes.InvalidArgument},
		"cross tenant create": {second(s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{TenantId: "globex", KeyName: "x"})), codes.PermissionDenied},
		"cross tenant list":   {second(s.TenantDEKListKeys(acme, &pb.TenantDEKRequest{TenantId: "globex"})), codes.PermissionDenied},
		"unsupported create":  {second(plain.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "x"})), codes.Unimplemented},
		"unsupported list":    {second(plain.TenantDEKListKeys(acme, &pb.TenantDEKRequest{})), codes.Unimplemented},
		"unconfigured create": {second(unconfigured.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "x"})), codes.Unimplemented},
		"unconfigured list":   {second(unconfigured.TenantDEKListKeys(acme, &pb.TenantDEKRequest{})), codes.Unimplemented},
	}
	for name, c := range cases {
		if got := status.Code(c.err); got != c.want {
			t.Errorf("%s: code %v (%v), want %v", name, got, c.err, c.want)
		}
	}
	// The refused cross-tenant create made nothing in globex.
	list, err := s.TenantDEKListKeys(tenant.WithTenantID(context.Background(), "globex"), &pb.TenantDEKRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.GetKeys()) != 0 {
		t.Fatalf("a refused cross-tenant create left keys in globex: %v", list.GetKeys())
	}
}

// disabledDEKKey creates "payments" for the caller, seals plaintext under it
// and disables it through the RPC, returning a ciphertext sealed before.
func disabledDEKKey(t *testing.T, s *qrdbServiceServer, ctx context.Context) []byte {
	t.Helper()
	if _, err := s.TenantDEKCreateKey(ctx, &pb.TenantDEKKeyRequest{KeyName: "payments"}); err != nil {
		t.Fatal(err)
	}
	enc, err := s.TenantDEKEncrypt(ctx, &pb.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card")})
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.TenantDEKDisableKey(ctx, &pb.TenantDEKKeyRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	if st.GetTenantId() != "acme" || st.GetKeyName() != "payments" || st.GetDisabledAtUnix() == 0 || st.GetDestroyedAtUnix() != 0 {
		t.Fatalf("TenantDEKDisableKey = %v, want acme/payments disabled and not destroyed", st)
	}
	return enc.GetCiphertext()
}

func TestTenantDEKDisableKey_EncryptAndDecryptAreFailedPrecondition(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	ct := disabledDEKKey(t, s, acme)

	for op, err := range map[string]error{
		"encrypt": second(s.TenantDEKEncrypt(acme, &pb.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("x")})),
		"decrypt": second(s.TenantDEKDecrypt(acme, &pb.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: ct})),
	} {
		if got := status.Code(err); got != codes.FailedPrecondition {
			t.Errorf("%s under a disabled key: code %v (%v), want FailedPrecondition", op, got, err)
		}
	}
	// The default keyring is not the named key.
	if _, err := s.TenantDEKEncrypt(acme, &pb.TenantDEKEncryptRequest{Plaintext: []byte("x")}); err != nil {
		t.Errorf("default encrypt after disabling payments: %v", err)
	}
}

func TestTenantDEKDestroyKey_StatusShowsTheTombstone(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	ct := disabledDEKKey(t, s, acme)
	before, err := s.TenantDEKStatus(acme, &pb.TenantDEKRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	if len(before.GetVersions()) != 1 || before.GetVersions()[0].GetProviderId() == "" || before.GetVersions()[0].GetKeyRef() == "" {
		t.Fatalf("status before destroy = %v, want one version naming its provider and key ref", before)
	}

	reply, err := s.TenantDEKDestroyKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	read, err := s.TenantDEKStatus(acme, &pb.TenantDEKRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	for from, st := range map[string]*pb.TenantDEKStatusResponse{"destroy": reply, "status": read} {
		if st.GetKeyName() != "payments" || st.GetDestroyedAtUnix() == 0 || len(st.GetVersions()) != 1 {
			t.Fatalf("%s reply = %v, want the payments tombstone", from, st)
		}
		for _, v := range st.GetVersions() {
			if v.GetProviderId() != "" || v.GetKeyRef() != "" {
				t.Errorf("%s reply: destroyed version %d names provider %q, key ref %q", from, v.GetVersion(), v.GetProviderId(), v.GetKeyRef())
			}
		}
	}
	for op, err := range map[string]error{
		"decrypt": second(s.TenantDEKDecrypt(acme, &pb.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: ct})),
		"disable": second(s.TenantDEKDisableKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"})),
	} {
		if got := status.Code(err); got != codes.FailedPrecondition {
			t.Errorf("%s of a destroyed key: code %v (%v), want FailedPrecondition", op, got, err)
		}
	}
}

// TestTenantDEKDisableKeyAndDestroyKey_ErrorClasses checks the refusals of
// both RPCs, that a refused cross-tenant call changes nothing, and that each
// RPC carries its own Admin-only permission.
func TestTenantDEKDisableKeyAndDestroyKey_ErrorClasses(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")
	if _, err := s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"}); err != nil {
		t.Fatal(err)
	}
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(dekProviderOnly{keyring})
	if err != nil {
		t.Fatal(err)
	}

	type rpc func(*qrdbServiceServer, context.Context, *pb.TenantDEKKeyRequest) (*pb.TenantDEKStatusResponse, error)
	for op, call := range map[string]rpc{
		"disable": (*qrdbServiceServer).TenantDEKDisableKey,
		"destroy": (*qrdbServiceServer).TenantDEKDestroyKey,
	} {
		for name, c := range map[string]struct {
			srv  *qrdbServiceServer
			ctx  context.Context
			req  *pb.TenantDEKKeyRequest
			want codes.Code
		}{
			"unknown name":          {s, acme, &pb.TenantDEKKeyRequest{KeyName: "nope"}, codes.NotFound},
			"empty name":            {s, acme, &pb.TenantDEKKeyRequest{}, codes.InvalidArgument},
			"invalid name":          {s, acme, &pb.TenantDEKKeyRequest{KeyName: "../x"}, codes.InvalidArgument},
			"cross tenant":          {s, globex, &pb.TenantDEKKeyRequest{TenantId: "acme", KeyName: "payments"}, codes.PermissionDenied},
			"another tenant's name": {s, globex, &pb.TenantDEKKeyRequest{KeyName: "payments"}, codes.NotFound},
			"unsupported":           {&qrdbServiceServer{dekSvc: plainSvc}, acme, &pb.TenantDEKKeyRequest{KeyName: "x"}, codes.Unimplemented},
			"unconfigured":          {&qrdbServiceServer{}, acme, &pb.TenantDEKKeyRequest{KeyName: "x"}, codes.Unimplemented},
		} {
			_, err := call(c.srv, c.ctx, c.req)
			if got := status.Code(err); got != c.want {
				t.Errorf("%s %s: code %v (%v), want %v", op, name, got, err, c.want)
			}
		}
	}
	st, err := s.TenantDEKStatus(acme, &pb.TenantDEKRequest{KeyName: "payments"})
	if err != nil || st.GetDisabledAtUnix() != 0 || st.GetDestroyedAtUnix() != 0 {
		t.Fatalf("status after refused calls = %v, %v; want an enabled key", st, err)
	}

	for method, want := range map[string]permission.Permission{
		pb.QRDBService_TenantDEKDisableKey_FullMethodName: permission.DEKDisable,
		pb.QRDBService_TenantDEKDestroyKey_FullMethodName: permission.DEKDestroy,
	} {
		if got, ok := middleware.LookupGRPCFromDescriptor(method); !ok || got != want {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, want)
		}
		if permission.HasRoleGrant(permission.RoleOperator, want) || !permission.HasRoleGrant(permission.RoleAdmin, want) {
			t.Errorf("%s must be held by Admin and not Operator", want)
		}
	}
}

// TestTenantDEKRewrapKey replaces the wrapping of a key version over the RPC:
// the key's ciphertexts still decrypt, the reply carries no key bytes, the
// refusals keep their classes and the RPC has its own Admin-only permission.
func TestTenantDEKRewrapKey(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")
	for _, name := range []string{"payments", "gone"} {
		if _, err := s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: name}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.TenantDEKDestroyKey(acme, &pb.TenantDEKKeyRequest{KeyName: "gone"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "payments"} {
		enc, err := s.TenantDEKEncrypt(acme, &pb.TenantDEKEncryptRequest{KeyName: name, Plaintext: []byte("card")})
		if err != nil {
			t.Fatal(err)
		}
		st, err := s.TenantDEKRewrapKey(acme, &pb.TenantDEKRewrapKeyRequest{KeyName: name, Version: 1})
		if err != nil || st.GetTenantId() != "acme" || st.GetKeyName() != name || st.GetCurrentVersion() != 1 || len(st.GetVersions()) != 1 {
			t.Fatalf("TenantDEKRewrapKey(%q) = %v, %v; want acme's key at version 1", name, st, err)
		}
		dec, err := s.TenantDEKDecrypt(acme, &pb.TenantDEKDecryptRequest{KeyName: name, Ciphertext: enc.GetCiphertext()})
		if err != nil || !bytes.Equal(dec.GetPlaintext(), []byte("card")) {
			t.Fatalf("decrypt under %q after the rewrap = %v, %v; want the sealed value", name, dec, err)
		}
	}

	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(dekProviderOnly{keyring})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		srv  *qrdbServiceServer
		ctx  context.Context
		req  *pb.TenantDEKRewrapKeyRequest
		want codes.Code
	}{
		"unknown name":    {s, acme, &pb.TenantDEKRewrapKeyRequest{KeyName: "nope", Version: 1}, codes.NotFound},
		"unknown version": {s, acme, &pb.TenantDEKRewrapKeyRequest{KeyName: "payments", Version: 9}, codes.NotFound},
		"no version":      {s, acme, &pb.TenantDEKRewrapKeyRequest{KeyName: "payments"}, codes.InvalidArgument},
		"invalid name":    {s, acme, &pb.TenantDEKRewrapKeyRequest{KeyName: "../x", Version: 1}, codes.InvalidArgument},
		"destroyed key":   {s, acme, &pb.TenantDEKRewrapKeyRequest{KeyName: "gone", Version: 1}, codes.FailedPrecondition},
		"cross tenant":    {s, globex, &pb.TenantDEKRewrapKeyRequest{TenantId: "acme", KeyName: "payments", Version: 1}, codes.PermissionDenied},
		"unsupported":     {&qrdbServiceServer{dekSvc: plainSvc}, acme, &pb.TenantDEKRewrapKeyRequest{Version: 1}, codes.Unimplemented},
		"unconfigured":    {&qrdbServiceServer{}, acme, &pb.TenantDEKRewrapKeyRequest{Version: 1}, codes.Unimplemented},
	} {
		_, err := c.srv.TenantDEKRewrapKey(c.ctx, c.req)
		if got := status.Code(err); got != c.want {
			t.Errorf("%s: code %v (%v), want %v", name, got, err, c.want)
		}
	}

	if got, ok := middleware.LookupGRPCFromDescriptor(pb.QRDBService_TenantDEKRewrapKey_FullMethodName); !ok || got != permission.DEKRewrapKey {
		t.Errorf("TenantDEKRewrapKey permission = %q (found %v), want %q", got, ok, permission.DEKRewrapKey)
	}
	if permission.HasRoleGrant(permission.RoleOperator, permission.DEKRewrapKey) || !permission.HasRoleGrant(permission.RoleAdmin, permission.DEKRewrapKey) {
		t.Errorf("%s must be held by Admin and not Operator", permission.DEKRewrapKey)
	}
}

// TestTenantDEK_StatusRotateEncryptDecryptByKeyName drives the four existing
// keyring RPCs with key_name set: each acts on that named key and leaves the
// default keyring alone, the status response names the key, and the refusals
// keep their classes. The four RPCs keep their permissions.
func TestTenantDEK_StatusRotateEncryptDecryptByKeyName(t *testing.T) {
	s := newDEKServiceServer(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	if _, err := s.TenantDEKCreateKey(acme, &pb.TenantDEKKeyRequest{KeyName: "payments"}); err != nil {
		t.Fatal(err)
	}

	st, err := s.TenantDEKStatus(acme, &pb.TenantDEKRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	if st.GetKeyName() != "payments" || st.GetTenantId() != "acme" || st.GetCurrentVersion() != 1 ||
		len(st.GetVersions()) != 1 || st.GetDisabledAtUnix() != 0 || st.GetDestroyedAtUnix() != 0 {
		t.Fatalf("TenantDEKStatus(payments) = %v, want acme/payments at version 1", st)
	}
	st, err = s.TenantDEKRotate(acme, &pb.TenantDEKRequest{KeyName: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	if st.GetKeyName() != "payments" || st.GetCurrentVersion() != 2 {
		t.Fatalf("TenantDEKRotate(payments) = %v, want payments at version 2", st)
	}
	def, err := s.TenantDEKStatus(acme, &pb.TenantDEKRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if def.GetKeyName() != "" || def.GetCurrentVersion() != 0 {
		t.Fatalf("default TenantDEKStatus after a named rotate = %v, want the unmade default keyring", def)
	}

	enc, err := s.TenantDEKEncrypt(acme, &pb.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card"), Aad: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	if enc.GetVersion() != 2 {
		t.Fatalf("named TenantDEKEncrypt version = %d, want 2", enc.GetVersion())
	}
	dec, err := s.TenantDEKDecrypt(acme, &pb.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: enc.GetCiphertext(), Aad: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dec.GetPlaintext(), []byte("card")) || dec.GetVersion() != 2 {
		t.Fatalf("named TenantDEKDecrypt = %v, want card at version 2", dec)
	}
	assertNoKeyBytesField(t, st)

	cases := map[string]struct {
		err  error
		want codes.Code
	}{
		"default decrypt of a named ciphertext": {second(s.TenantDEKDecrypt(acme, &pb.TenantDEKDecryptRequest{Ciphertext: enc.GetCiphertext(), Aad: []byte("a")})), codes.InvalidArgument},
		"unknown status":                        {second(s.TenantDEKStatus(acme, &pb.TenantDEKRequest{KeyName: "nope"})), codes.NotFound},
		"unknown rotate":                        {second(s.TenantDEKRotate(acme, &pb.TenantDEKRequest{KeyName: "nope"})), codes.NotFound},
		"unknown encrypt":                       {second(s.TenantDEKEncrypt(acme, &pb.TenantDEKEncryptRequest{KeyName: "nope", Plaintext: []byte("x")})), codes.NotFound},
		"unknown decrypt":                       {second(s.TenantDEKDecrypt(acme, &pb.TenantDEKDecryptRequest{KeyName: "nope", Ciphertext: enc.GetCiphertext()})), codes.NotFound},
		"another tenant's name":                 {second(s.TenantDEKStatus(tenant.WithTenantID(context.Background(), "globex"), &pb.TenantDEKRequest{KeyName: "payments"})), codes.NotFound},
		"invalid name":                          {second(s.TenantDEKEncrypt(acme, &pb.TenantDEKEncryptRequest{KeyName: "a/b", Plaintext: []byte("x")})), codes.InvalidArgument},
		"cross tenant status":                   {second(s.TenantDEKStatus(acme, &pb.TenantDEKRequest{TenantId: "globex", KeyName: "payments"})), codes.PermissionDenied},
		"cross tenant decrypt":                  {second(s.TenantDEKDecrypt(tenant.WithTenantID(context.Background(), "globex"), &pb.TenantDEKDecryptRequest{TenantId: "acme", KeyName: "payments", Ciphertext: enc.GetCiphertext(), Aad: []byte("a")})), codes.PermissionDenied},
	}
	for name, c := range cases {
		if got := status.Code(c.err); got != c.want {
			t.Errorf("%s: code %v (%v), want %v", name, got, c.err, c.want)
		}
	}

	// A key name does not change which permission an RPC needs.
	for method, want := range map[string]permission.Permission{
		pb.QRDBService_TenantDEKStatus_FullMethodName:  permission.DEKStatus,
		pb.QRDBService_TenantDEKRotate_FullMethodName:  permission.DEKRotate,
		pb.QRDBService_TenantDEKEncrypt_FullMethodName: permission.DEKEncrypt,
		pb.QRDBService_TenantDEKDecrypt_FullMethodName: permission.DEKDecrypt,
	} {
		if got, ok := middleware.LookupGRPCFromDescriptor(method); !ok || got != want {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, want)
		}
	}
}
