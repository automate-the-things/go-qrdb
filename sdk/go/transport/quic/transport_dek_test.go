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

package quic

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dekwire"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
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

// startDEKServer serves the dek.* methods from the production keyring
// service over the QUIC wire harness, framing replies exactly as
// pkg/api/quic does, and returns a connected SDK client.
func startDEKServer(t *testing.T) *Transport {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	reply := func(m proto.Message, err error) (uint16, []byte) {
		if err != nil {
			return wire.StatusFailedPrecondition, []byte(err.Error())
		}
		out, merr := proto.Marshal(m)
		if merr != nil {
			return wire.StatusError, []byte(merr.Error())
		}
		return wire.StatusOK, out
	}
	srv.SetResponder("dek.Encrypt", func(p []byte) (uint16, []byte) {
		var in pb.TenantDEKEncryptRequest
		if err := proto.Unmarshal(p, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		s, err := svc.Encrypt(ctx, in.GetTenantId(), in.GetKeyName(), in.GetPlaintext(), in.GetAad())
		if err != nil {
			return reply(nil, err)
		}
		return reply(&pb.TenantDEKEncryptResponse{Ciphertext: s.Ciphertext, Version: s.Version}, nil)
	})
	srv.SetResponder("dek.Decrypt", func(p []byte) (uint16, []byte) {
		var in pb.TenantDEKDecryptRequest
		if err := proto.Unmarshal(p, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		o, err := svc.Decrypt(ctx, in.GetTenantId(), in.GetKeyName(), in.GetCiphertext(), in.GetAad())
		if err != nil {
			return reply(nil, err)
		}
		return reply(&pb.TenantDEKDecryptResponse{Plaintext: o.Plaintext, Version: o.Version}, nil)
	})
	srv.SetResponder("dek.Rewrap", func(p []byte) (uint16, []byte) {
		var in pb.TenantDEKRewrapRequest
		if err := proto.Unmarshal(p, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		r, err := svc.Rewrap(ctx, in.GetTenantId(), in.GetCiphertext(), in.GetAad())
		if err != nil {
			return reply(nil, err)
		}
		return reply(&pb.TenantDEKRewrapResponse{Ciphertext: r.Ciphertext, FromVersion: r.FromVersion, ToVersion: r.ToVersion}, nil)
	})
	srv.SetResponder("dek.Retire", func(p []byte) (uint16, []byte) {
		var in pb.TenantDEKRetireRequest
		if err := proto.Unmarshal(p, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		st, err := svc.Retire(ctx, in.GetTenantId(), in.GetVersion())
		if err != nil {
			return reply(nil, err)
		}
		return reply(dekwire.StatusProto(st), nil)
	})
	srv.SetResponder("dek.ListKeys", func(p []byte) (uint16, []byte) {
		var in pb.TenantDEKRequest
		if err := proto.Unmarshal(p, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		keys, err := svc.ListKeys(ctx, in.GetTenantId())
		if err != nil {
			return reply(nil, err)
		}
		return reply(dekwire.ListKeysProto(keys), nil)
	})
	// keyOp serves a method whose request names a tenant and a key. Each
	// decodes the message type pkg/api/quic decodes for that method.
	type keyRequest interface {
		proto.Message
		GetTenantId() string
		GetKeyName() string
	}
	keyOp := func(method string, newReq func() keyRequest, op func(context.Context, string, string) (*dek.Status, error), out func(*dek.Status) proto.Message) {
		srv.SetResponder(method, func(p []byte) (uint16, []byte) {
			in := newReq()
			if err := proto.Unmarshal(p, in); err != nil {
				return wire.StatusInvalidArgument, []byte(err.Error())
			}
			st, err := op(ctx, in.GetTenantId(), in.GetKeyName())
			if err != nil {
				return reply(nil, err)
			}
			return reply(out(st), nil)
		})
	}
	keyringReq := func() keyRequest { return new(pb.TenantDEKRequest) }
	keyReq := func() keyRequest { return new(pb.TenantDEKKeyRequest) }
	status := func(st *dek.Status) proto.Message { return dekwire.StatusProto(st) }
	keyOp("dek.Status", keyringReq, svc.Status, status)
	keyOp("dek.Rotate", keyringReq, svc.Rotate, status)
	keyOp("dek.DisableKey", keyReq, svc.DisableKey, status)
	keyOp("dek.DestroyKey", keyReq, svc.DestroyKey, status)
	srv.SetResponder("dek.RewrapKey", func(p []byte) (uint16, []byte) {
		var in pb.TenantDEKRewrapKeyRequest
		if err := proto.Unmarshal(p, &in); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		st, err := svc.RewrapKey(ctx, in.GetTenantId(), in.GetKeyName(), in.GetVersion())
		if err != nil {
			return reply(nil, err)
		}
		return reply(dekwire.StatusProto(st), nil)
	})
	keyOp("dek.CreateKey", keyReq, svc.CreateKey, func(st *dek.Status) proto.Message {
		return dekwire.KeyProto(dekwire.KeyInfoOf(st))
	})
	return tr
}

func TestQUICDEK_LifecycleOverTheWire(t *testing.T) {
	tr := startDEKServer(t)
	ctx := context.Background()
	aad := []byte("path=db/password|v=1")

	enc, err := tr.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), AAD: aad})
	if err != nil || enc.Version != 1 {
		t.Fatalf("encrypt = %+v, %v", enc, err)
	}
	st, err := tr.TenantDEKRotate(ctx, &transport.TenantDEKRequest{})
	if err != nil || st.CurrentVersion != 2 {
		t.Fatalf("rotate = %+v, %v", st, err)
	}
	rw, err := tr.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{Ciphertext: enc.Ciphertext, AAD: aad})
	if err != nil || rw.ToVersion != 2 {
		t.Fatalf("rewrap = %+v, %v", rw, err)
	}
	st, err = tr.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1})
	if err != nil || st.Versions[0].RetiredAt == nil {
		t.Fatalf("retire = %+v, %v", st, err)
	}
	dec, err := tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: rw.Ciphertext, AAD: aad})
	if err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) || dec.Version != 2 {
		t.Fatalf("decrypt = %+v, %v", dec, err)
	}
	if st, err = tr.TenantDEKStatus(ctx, &transport.TenantDEKRequest{}); err != nil || len(st.Versions) != 2 {
		t.Fatalf("status = %+v, %v", st, err)
	}
	if _, err := tr.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext, AAD: aad}); err == nil {
		t.Fatal("a retired version must not decrypt")
	}
}

// TestQUICDEK_NamedKeyLifecycle drives one named key through its
// whole life; the default keyring beside it is untouched.
func TestQUICDEK_NamedKeyLifecycle(t *testing.T) {
	tr := startDEKServer(t)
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

func TestQUICDEK_NilRequests(t *testing.T) {
	tr := startDEKServer(t)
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
			t.Errorf("%s(nil): %v", op, err)
		}
	}
}
