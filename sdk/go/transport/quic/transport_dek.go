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
	"context"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dekconv"
)

// Compile-time interface assertion.
var _ transport.DEKClient = (*Transport)(nil)

// DEKClient implementation: the dek.* QUIC methods, framed with the gRPC
// protobuf messages. The server handlers live in pkg/api/quic/handlers_dek.go.

// TenantDEKStatus returns the caller's keyring versions.
func (t *Transport) TenantDEKStatus(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKStatus")
	}
	var resp pb.TenantDEKStatusResponse
	if err := t.protoCall(ctx, "dek.Status", &pb.TenantDEKRequest{TenantId: req.TenantID, KeyName: req.KeyName}, &resp); err != nil {
		return nil, err
	}
	return dekconv.Status(&resp), nil
}

// TenantDEKRotate adds a key version and makes it current.
func (t *Transport) TenantDEKRotate(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKRotate")
	}
	var resp pb.TenantDEKStatusResponse
	if err := t.protoCall(ctx, "dek.Rotate", &pb.TenantDEKRequest{TenantId: req.TenantID, KeyName: req.KeyName}, &resp); err != nil {
		return nil, err
	}
	return dekconv.Status(&resp), nil
}

// TenantDEKRetire destroys an old key version.
func (t *Transport) TenantDEKRetire(ctx context.Context, req *transport.TenantDEKRetireRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKRetire")
	}
	var resp pb.TenantDEKStatusResponse
	if err := t.protoCall(ctx, "dek.Retire", &pb.TenantDEKRetireRequest{TenantId: req.TenantID, Version: req.Version}, &resp); err != nil {
		return nil, err
	}
	return dekconv.Status(&resp), nil
}

// TenantDEKEncrypt seals plaintext under the current key version.
func (t *Transport) TenantDEKEncrypt(ctx context.Context, req *transport.TenantDEKEncryptRequest) (*transport.TenantDEKEncryptResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKEncrypt")
	}
	var resp pb.TenantDEKEncryptResponse
	in := &pb.TenantDEKEncryptRequest{TenantId: req.TenantID, KeyName: req.KeyName, Plaintext: req.Plaintext, Aad: req.AAD}
	if err := t.protoCall(ctx, "dek.Encrypt", in, &resp); err != nil {
		return nil, err
	}
	return dekconv.Encrypt(&resp), nil
}

// TenantDEKDecrypt opens a ciphertext sealed for the caller's tenant.
func (t *Transport) TenantDEKDecrypt(ctx context.Context, req *transport.TenantDEKDecryptRequest) (*transport.TenantDEKDecryptResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKDecrypt")
	}
	var resp pb.TenantDEKDecryptResponse
	in := &pb.TenantDEKDecryptRequest{TenantId: req.TenantID, KeyName: req.KeyName, Ciphertext: req.Ciphertext, Aad: req.AAD}
	if err := t.protoCall(ctx, "dek.Decrypt", in, &resp); err != nil {
		return nil, err
	}
	return dekconv.Decrypt(&resp), nil
}

// TenantDEKRewrap re-seals a ciphertext under the current key version.
func (t *Transport) TenantDEKRewrap(ctx context.Context, req *transport.TenantDEKRewrapRequest) (*transport.TenantDEKRewrapResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKRewrap")
	}
	var resp pb.TenantDEKRewrapResponse
	in := &pb.TenantDEKRewrapRequest{TenantId: req.TenantID, Ciphertext: req.Ciphertext, Aad: req.AAD}
	if err := t.protoCall(ctx, "dek.Rewrap", in, &resp); err != nil {
		return nil, err
	}
	return dekconv.Rewrap(&resp), nil
}

// TenantDEKCreateKey creates a named key at version 1. The result names the key; it
// carries no key material.
func (t *Transport) TenantDEKCreateKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKKey, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKCreateKey")
	}
	var resp pb.TenantDEKKey
	if err := t.protoCall(ctx, "dek.CreateKey", &pb.TenantDEKKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName}, &resp); err != nil {
		return nil, err
	}
	return dekconv.Key(&resp), nil
}

// TenantDEKListKeys lists the caller's named keys, sorted by name.
func (t *Transport) TenantDEKListKeys(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKListKeysResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKListKeys")
	}
	var resp pb.TenantDEKListKeysResponse
	if err := t.protoCall(ctx, "dek.ListKeys", &pb.TenantDEKRequest{TenantId: req.TenantID}, &resp); err != nil {
		return nil, err
	}
	return dekconv.ListKeys(&resp), nil
}

// TenantDEKDisableKey disables a named key: encrypt, decrypt and rotate under
// its name are refused from then on.
func (t *Transport) TenantDEKDisableKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKDisableKey")
	}
	var resp pb.TenantDEKStatusResponse
	if err := t.protoCall(ctx, "dek.DisableKey", &pb.TenantDEKKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName}, &resp); err != nil {
		return nil, err
	}
	return dekconv.Status(&resp), nil
}

// TenantDEKDestroyKey destroys the key of every version of a named key. The
// name stays taken and the result is the tombstone's status.
func (t *Transport) TenantDEKDestroyKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKDestroyKey")
	}
	var resp pb.TenantDEKStatusResponse
	if err := t.protoCall(ctx, "dek.DestroyKey", &pb.TenantDEKKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName}, &resp); err != nil {
		return nil, err
	}
	return dekconv.Status(&resp), nil
}

// TenantDEKRewrapKey wraps the key of one version again under the currently
// configured wrapping key. The key itself does not change.
func (t *Transport) TenantDEKRewrapKey(ctx context.Context, req *transport.TenantDEKRewrapKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, dekNilRequest("TenantDEKRewrapKey")
	}
	var resp pb.TenantDEKStatusResponse
	in := &pb.TenantDEKRewrapKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName, Version: req.Version}
	if err := t.protoCall(ctx, "dek.RewrapKey", in, &resp); err != nil {
		return nil, err
	}
	return dekconv.Status(&resp), nil
}

// protoCall frames in, invokes method and decodes the reply into out.
func (t *Transport) protoCall(ctx context.Context, method string, in, out proto.Message) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	payload, err := proto.Marshal(in)
	if err != nil {
		return &marshalError{Err: err}
	}
	reply, err := t.call(ctx, method, payload)
	if err != nil {
		return err
	}
	if err := proto.Unmarshal(reply, out); err != nil {
		return &unmarshalError{Err: err}
	}
	return nil
}

// dekNilRequest is the error for a nil request struct.
func dekNilRequest(method string) error {
	return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
}
