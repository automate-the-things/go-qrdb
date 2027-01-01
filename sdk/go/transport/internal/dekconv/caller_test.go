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

package dekconv

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// dekClient is a QRDBServiceClient that answers the tenant-DEK RPCs the
// way the server's gRPC handler does: it records the request it was sent and
// returns either the canned response or the canned error. Any other RPC
// panics through the nil embedded interface, so a Caller that reached for
// the wrong method fails loudly.
type dekClient struct {
	pb.QRDBServiceClient

	err error

	statusReq    *pb.TenantDEKRequest
	rotateReq    *pb.TenantDEKRequest
	retireReq    *pb.TenantDEKRetireRequest
	encryptReq   *pb.TenantDEKEncryptRequest
	decryptReq   *pb.TenantDEKDecryptRequest
	rewrapReq    *pb.TenantDEKRewrapRequest
	createReq    *pb.TenantDEKKeyRequest
	listReq      *pb.TenantDEKRequest
	disableReq   *pb.TenantDEKKeyRequest
	destroyReq   *pb.TenantDEKKeyRequest
	rewrapKeyReq *pb.TenantDEKRewrapKeyRequest

	statusResp *pb.TenantDEKStatusResponse
}

var _ pb.QRDBServiceClient = (*dekClient)(nil)

func (c *dekClient) TenantDEKStatus(_ context.Context, in *pb.TenantDEKRequest, _ ...grpc.CallOption) (*pb.TenantDEKStatusResponse, error) {
	c.statusReq = in
	if c.err != nil {
		return nil, c.err
	}
	return c.statusResp, nil
}

func (c *dekClient) TenantDEKRotate(_ context.Context, in *pb.TenantDEKRequest, _ ...grpc.CallOption) (*pb.TenantDEKStatusResponse, error) {
	c.rotateReq = in
	if c.err != nil {
		return nil, c.err
	}
	return c.statusResp, nil
}

func (c *dekClient) TenantDEKRetire(_ context.Context, in *pb.TenantDEKRetireRequest, _ ...grpc.CallOption) (*pb.TenantDEKStatusResponse, error) {
	c.retireReq = in
	if c.err != nil {
		return nil, c.err
	}
	return c.statusResp, nil
}

func (c *dekClient) TenantDEKEncrypt(_ context.Context, in *pb.TenantDEKEncryptRequest, _ ...grpc.CallOption) (*pb.TenantDEKEncryptResponse, error) {
	c.encryptReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKEncryptResponse{Ciphertext: append([]byte("ct:"), in.GetPlaintext()...), Version: 4}, nil
}

func (c *dekClient) TenantDEKDecrypt(_ context.Context, in *pb.TenantDEKDecryptRequest, _ ...grpc.CallOption) (*pb.TenantDEKDecryptResponse, error) {
	c.decryptReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKDecryptResponse{Plaintext: bytes.TrimPrefix(in.GetCiphertext(), []byte("ct:")), Version: 4}, nil
}

func (c *dekClient) TenantDEKRewrap(_ context.Context, in *pb.TenantDEKRewrapRequest, _ ...grpc.CallOption) (*pb.TenantDEKRewrapResponse, error) {
	c.rewrapReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKRewrapResponse{Ciphertext: in.GetCiphertext(), FromVersion: 3, ToVersion: 4}, nil
}

func (c *dekClient) TenantDEKCreateKey(_ context.Context, in *pb.TenantDEKKeyRequest, _ ...grpc.CallOption) (*pb.TenantDEKKey, error) {
	c.createReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKKey{TenantId: in.GetTenantId(), Name: in.GetKeyName(), CurrentVersion: 1}, nil
}

func (c *dekClient) TenantDEKListKeys(_ context.Context, in *pb.TenantDEKRequest, _ ...grpc.CallOption) (*pb.TenantDEKListKeysResponse, error) {
	c.listReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKListKeysResponse{Keys: []*pb.TenantDEKKey{{Name: "billing"}, {Name: "payments"}}}, nil
}

func (c *dekClient) TenantDEKDisableKey(_ context.Context, in *pb.TenantDEKKeyRequest, _ ...grpc.CallOption) (*pb.TenantDEKStatusResponse, error) {
	c.disableReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKStatusResponse{KeyName: in.GetKeyName(), DisabledAtUnix: 300}, nil
}

func (c *dekClient) TenantDEKDestroyKey(_ context.Context, in *pb.TenantDEKKeyRequest, _ ...grpc.CallOption) (*pb.TenantDEKStatusResponse, error) {
	c.destroyReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKStatusResponse{KeyName: in.GetKeyName(), DestroyedAtUnix: 400}, nil
}

func (c *dekClient) TenantDEKRewrapKey(_ context.Context, in *pb.TenantDEKRewrapKeyRequest, _ ...grpc.CallOption) (*pb.TenantDEKStatusResponse, error) {
	c.rewrapKeyReq = in
	if c.err != nil {
		return nil, c.err
	}
	return &pb.TenantDEKStatusResponse{TenantId: in.GetTenantId(), KeyName: in.GetKeyName(), CurrentVersion: 5}, nil
}

// mappedError is what the test's MapError wraps a client error in, so a test
// can see both which method was named and that the original error survived.
type mappedError struct {
	method string
	err    error
}

func (e *mappedError) Error() string { return e.method + ": " + e.err.Error() }
func (e *mappedError) Unwrap() error { return e.err }

func newCaller(c *dekClient) Caller {
	return Caller{Client: c, MapError: func(method string, err error) error {
		return &mappedError{method: method, err: err}
	}}
}

func TestCallerStatusRotateRetireForwardAndConvert(t *testing.T) {
	c := &dekClient{statusResp: &pb.TenantDEKStatusResponse{
		TenantId: "acme", Algorithm: "AES-256-GCM", CurrentVersion: 2,
		Versions: []*pb.TenantDEKVersion{{Version: 1, CreatedAtUnix: 10, RetiredAtUnix: 20}, {Version: 2, CreatedAtUnix: 15}},
	}}
	caller := newCaller(c)
	ctx := context.Background()

	st, err := caller.Status(ctx, &transport.TenantDEKRequest{TenantID: "acme"})
	if err != nil || c.statusReq.GetTenantId() != "acme" {
		t.Fatalf("Status: err=%v req=%v", err, c.statusReq)
	}
	if st.CurrentVersion != 2 || len(st.Versions) != 2 || st.Versions[0].RetiredAt == nil {
		t.Fatalf("Status = %+v", st)
	}

	if _, err := caller.Rotate(ctx, &transport.TenantDEKRequest{TenantID: "acme"}); err != nil || c.rotateReq.GetTenantId() != "acme" {
		t.Fatalf("Rotate: err=%v req=%v", err, c.rotateReq)
	}

	st, err = caller.Retire(ctx, &transport.TenantDEKRetireRequest{TenantID: "acme", Version: 1})
	if err != nil || c.retireReq.GetTenantId() != "acme" || c.retireReq.GetVersion() != 1 {
		t.Fatalf("Retire: err=%v req=%v", err, c.retireReq)
	}
	if st.Algorithm != "AES-256-GCM" {
		t.Fatalf("Retire = %+v", st)
	}
}

func TestCallerEncryptDecryptRewrapCarryAAD(t *testing.T) {
	c := &dekClient{}
	caller := newCaller(c)
	ctx := context.Background()
	aad := []byte("row-7")

	enc, err := caller.Encrypt(ctx, &transport.TenantDEKEncryptRequest{TenantID: "acme", Plaintext: []byte("secret"), AAD: aad})
	if err != nil || !bytes.Equal(c.encryptReq.GetAad(), aad) || c.encryptReq.GetTenantId() != "acme" {
		t.Fatalf("Encrypt: err=%v req=%v", err, c.encryptReq)
	}
	if string(enc.Ciphertext) != "ct:secret" || enc.Version != 4 {
		t.Fatalf("Encrypt = %+v", enc)
	}

	dec, err := caller.Decrypt(ctx, &transport.TenantDEKDecryptRequest{TenantID: "acme", Ciphertext: enc.Ciphertext, AAD: aad})
	if err != nil || !bytes.Equal(c.decryptReq.GetAad(), aad) {
		t.Fatalf("Decrypt: err=%v req=%v", err, c.decryptReq)
	}
	if string(dec.Plaintext) != "secret" || dec.Version != 4 {
		t.Fatalf("Decrypt = %+v", dec)
	}

	rw, err := caller.Rewrap(ctx, &transport.TenantDEKRewrapRequest{TenantID: "acme", Ciphertext: enc.Ciphertext, AAD: aad})
	if err != nil || !bytes.Equal(c.rewrapReq.GetAad(), aad) || c.rewrapReq.GetTenantId() != "acme" {
		t.Fatalf("Rewrap: err=%v req=%v", err, c.rewrapReq)
	}
	if rw.FromVersion != 3 || rw.ToVersion != 4 || !bytes.Equal(rw.Ciphertext, enc.Ciphertext) {
		t.Fatalf("Rewrap = %+v", rw)
	}
}

// TestCallerRewrapKeyForwardsKeyAndVersion: the key name and the version to
// wrap again reach the RPC, and the key's status comes back.
func TestCallerRewrapKeyForwardsKeyAndVersion(t *testing.T) {
	c := &dekClient{}
	st, err := newCaller(c).RewrapKey(context.Background(), &transport.TenantDEKRewrapKeyRequest{TenantID: "acme", KeyName: "billing", Version: 3})
	if err != nil || c.rewrapKeyReq.GetTenantId() != "acme" || c.rewrapKeyReq.GetKeyName() != "billing" || c.rewrapKeyReq.GetVersion() != 3 {
		t.Fatalf("RewrapKey: err=%v req=%v", err, c.rewrapKeyReq)
	}
	if st.TenantID != "acme" || st.KeyName != "billing" || st.CurrentVersion != 5 {
		t.Fatalf("RewrapKey = %+v", st)
	}
}

// TestCallerMapsClientErrorsWithMethodName: every RPC failure goes through
// MapError under the RPC's own name, and the client's error is not lost.
func TestCallerMapsClientErrorsWithMethodName(t *testing.T) {
	wire := errors.New("unavailable")
	caller := newCaller(&dekClient{err: wire})
	ctx := context.Background()

	calls := map[string]func() error{
		"TenantDEKStatus": func() error {
			_, err := caller.Status(ctx, &transport.TenantDEKRequest{TenantID: "a"})
			return err
		},
		"TenantDEKRotate": func() error {
			_, err := caller.Rotate(ctx, &transport.TenantDEKRequest{TenantID: "a"})
			return err
		},
		"TenantDEKRetire": func() error {
			_, err := caller.Retire(ctx, &transport.TenantDEKRetireRequest{TenantID: "a", Version: 1})
			return err
		},
		"TenantDEKEncrypt": func() error {
			_, err := caller.Encrypt(ctx, &transport.TenantDEKEncryptRequest{TenantID: "a"})
			return err
		},
		"TenantDEKDecrypt": func() error {
			_, err := caller.Decrypt(ctx, &transport.TenantDEKDecryptRequest{TenantID: "a"})
			return err
		},
		"TenantDEKRewrap": func() error {
			_, err := caller.Rewrap(ctx, &transport.TenantDEKRewrapRequest{TenantID: "a"})
			return err
		},
		"TenantDEKCreateKey": func() error {
			_, err := caller.CreateKey(ctx, &transport.TenantDEKKeyRequest{TenantID: "a"})
			return err
		},
		"TenantDEKListKeys": func() error {
			_, err := caller.ListKeys(ctx, &transport.TenantDEKRequest{TenantID: "a"})
			return err
		},
		"TenantDEKDisableKey": func() error {
			_, err := caller.DisableKey(ctx, &transport.TenantDEKKeyRequest{TenantID: "a"})
			return err
		},
		"TenantDEKDestroyKey": func() error {
			_, err := caller.DestroyKey(ctx, &transport.TenantDEKKeyRequest{TenantID: "a"})
			return err
		},
		"TenantDEKRewrapKey": func() error {
			_, err := caller.RewrapKey(ctx, &transport.TenantDEKRewrapKeyRequest{TenantID: "a", Version: 1})
			return err
		},
	}
	for method, call := range calls {
		err := call()
		var me *mappedError
		if !errors.As(err, &me) || me.method != method || !errors.Is(err, wire) {
			t.Fatalf("%s: err = %v", method, err)
		}
	}
}

// TestCallerRefusesNilRequestsWithoutCalling: a nil request is a typed
// RequestError naming the RPC, and the client is never reached.
func TestCallerRefusesNilRequestsWithoutCalling(t *testing.T) {
	c := &dekClient{}
	caller := newCaller(c)
	ctx := context.Background()

	calls := map[string]func() error{
		"TenantDEKStatus": func() error { _, err := caller.Status(ctx, nil); return err },
		"TenantDEKRotate": func() error { _, err := caller.Rotate(ctx, nil); return err },
		"TenantDEKRetire": func() error { _, err := caller.Retire(ctx, nil); return err },
		"TenantDEKEncrypt": func() error {
			_, err := caller.Encrypt(ctx, nil)
			return err
		},
		"TenantDEKDecrypt": func() error {
			_, err := caller.Decrypt(ctx, nil)
			return err
		},
		"TenantDEKRewrap": func() error { _, err := caller.Rewrap(ctx, nil); return err },
		"TenantDEKCreateKey": func() error {
			_, err := caller.CreateKey(ctx, nil)
			return err
		},
		"TenantDEKListKeys": func() error {
			_, err := caller.ListKeys(ctx, nil)
			return err
		},
		"TenantDEKDisableKey": func() error {
			_, err := caller.DisableKey(ctx, nil)
			return err
		},
		"TenantDEKDestroyKey": func() error {
			_, err := caller.DestroyKey(ctx, nil)
			return err
		},
		"TenantDEKRewrapKey": func() error {
			_, err := caller.RewrapKey(ctx, nil)
			return err
		},
	}
	for method, call := range calls {
		err := call()
		var re *transport.RequestError
		var ne *transport.NilRequestError
		if !errors.As(err, &re) || re.Method != method || !errors.As(err, &ne) {
			t.Fatalf("%s: err = %v", method, err)
		}
	}
	if c.statusReq != nil || c.rotateReq != nil || c.retireReq != nil || c.encryptReq != nil || c.decryptReq != nil || c.rewrapReq != nil ||
		c.createReq != nil || c.listReq != nil || c.disableReq != nil || c.destroyReq != nil || c.rewrapKeyReq != nil {
		t.Fatal("a nil request reached the client")
	}
}
