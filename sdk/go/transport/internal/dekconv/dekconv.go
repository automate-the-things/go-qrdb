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

// Package dekconv converts the protobuf tenant DEK keyring messages into the
// transport-neutral types, and issues the keyring RPCs over a QRDBService
// client. The gRPC, Unix and QUIC transports exchange the same protobuf
// messages, so both live here once. It is internal: only the transport
// implementations may import it.
package dekconv

import (
	"context"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Status converts a protobuf keyring status. Timestamps travel as Unix
// seconds; a zero retired_at_unix means the version is live, and a zero
// disabled_at_unix or destroyed_at_unix leaves the named key's DisabledAt or
// DestroyedAt nil, as the default keyring's always are.
func Status(resp *pb.TenantDEKStatusResponse) *transport.TenantDEKStatusResponse {
	out := &transport.TenantDEKStatusResponse{
		TenantID:       resp.GetTenantId(),
		Algorithm:      resp.GetAlgorithm(),
		CurrentVersion: resp.GetCurrentVersion(),
		Versions:       make([]transport.TenantDEKVersion, 0, len(resp.GetVersions())),
		KeyName:        resp.GetKeyName(),
		DisabledAt:     optionalTime(resp.GetDisabledAtUnix()),
		DestroyedAt:    optionalTime(resp.GetDestroyedAtUnix()),
	}
	for _, v := range resp.GetVersions() {
		tv := transport.TenantDEKVersion{
			Version:    v.GetVersion(),
			CreatedAt:  time.Unix(v.GetCreatedAtUnix(), 0).UTC(),
			ProviderID: v.GetProviderId(),
			KeyRef:     v.GetKeyRef(),
			RetiredAt:  optionalTime(v.GetRetiredAtUnix()),
		}
		out.Versions = append(out.Versions, tv)
	}
	return out
}

// Encrypt converts a protobuf encrypt response.
func Encrypt(resp *pb.TenantDEKEncryptResponse) *transport.TenantDEKEncryptResponse {
	return &transport.TenantDEKEncryptResponse{Ciphertext: resp.GetCiphertext(), Version: resp.GetVersion()}
}

// Decrypt converts a protobuf decrypt response.
func Decrypt(resp *pb.TenantDEKDecryptResponse) *transport.TenantDEKDecryptResponse {
	return &transport.TenantDEKDecryptResponse{Plaintext: resp.GetPlaintext(), Version: resp.GetVersion()}
}

// Rewrap converts a protobuf rewrap response.
func Rewrap(resp *pb.TenantDEKRewrapResponse) *transport.TenantDEKRewrapResponse {
	return &transport.TenantDEKRewrapResponse{
		Ciphertext:  resp.GetCiphertext(),
		FromVersion: resp.GetFromVersion(),
		ToVersion:   resp.GetToVersion(),
	}
}

// Key converts a protobuf named key. A zero disabled_at_unix or
// destroyed_at_unix leaves DisabledAt or DestroyedAt nil.
func Key(resp *pb.TenantDEKKey) *transport.TenantDEKKey {
	return &transport.TenantDEKKey{
		TenantID:       resp.GetTenantId(),
		Name:           resp.GetName(),
		Algorithm:      resp.GetAlgorithm(),
		CurrentVersion: resp.GetCurrentVersion(),
		CreatedAt:      time.Unix(resp.GetCreatedAtUnix(), 0).UTC(),
		DisabledAt:     optionalTime(resp.GetDisabledAtUnix()),
		DestroyedAt:    optionalTime(resp.GetDestroyedAtUnix()),
		ProviderID:     resp.GetProviderId(),
		KeyRef:         resp.GetKeyRef(),
	}
}

// ListKeys converts a protobuf named-key list. Keys is never nil.
func ListKeys(resp *pb.TenantDEKListKeysResponse) *transport.TenantDEKListKeysResponse {
	out := &transport.TenantDEKListKeysResponse{Keys: make([]transport.TenantDEKKey, 0, len(resp.GetKeys()))}
	for _, k := range resp.GetKeys() {
		out.Keys = append(out.Keys, *Key(k))
	}
	return out
}

// optionalTime converts Unix seconds to UTC, and zero to nil.
func optionalTime(unix int64) *time.Time {
	if unix == 0 {
		return nil
	}
	at := time.Unix(unix, 0).UTC()
	return &at
}

// Caller issues the TenantDEK* RPCs over a QRDBService client and converts
// the results. The gRPC and Unix transports drive the same protobuf client,
// so they share this rather than each carrying a copy; each supplies its own
// closed-transport check and error mapping.
type Caller struct {
	Client   pb.QRDBServiceClient
	MapError func(method string, err error) error
}

// Status issues TenantDEKStatus.
func (c Caller) Status(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKStatus")
	}
	resp, err := c.Client.TenantDEKStatus(ctx, &pb.TenantDEKRequest{TenantId: req.TenantID, KeyName: req.KeyName})
	if err != nil {
		return nil, c.MapError("TenantDEKStatus", err)
	}
	return Status(resp), nil
}

// Rotate issues TenantDEKRotate.
func (c Caller) Rotate(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKRotate")
	}
	resp, err := c.Client.TenantDEKRotate(ctx, &pb.TenantDEKRequest{TenantId: req.TenantID, KeyName: req.KeyName})
	if err != nil {
		return nil, c.MapError("TenantDEKRotate", err)
	}
	return Status(resp), nil
}

// Retire issues TenantDEKRetire.
func (c Caller) Retire(ctx context.Context, req *transport.TenantDEKRetireRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKRetire")
	}
	resp, err := c.Client.TenantDEKRetire(ctx, &pb.TenantDEKRetireRequest{TenantId: req.TenantID, Version: req.Version})
	if err != nil {
		return nil, c.MapError("TenantDEKRetire", err)
	}
	return Status(resp), nil
}

// Encrypt issues TenantDEKEncrypt.
func (c Caller) Encrypt(ctx context.Context, req *transport.TenantDEKEncryptRequest) (*transport.TenantDEKEncryptResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKEncrypt")
	}
	resp, err := c.Client.TenantDEKEncrypt(ctx, &pb.TenantDEKEncryptRequest{
		TenantId:  req.TenantID,
		KeyName:   req.KeyName,
		Plaintext: req.Plaintext,
		Aad:       req.AAD,
	})
	if err != nil {
		return nil, c.MapError("TenantDEKEncrypt", err)
	}
	return Encrypt(resp), nil
}

// Decrypt issues TenantDEKDecrypt.
func (c Caller) Decrypt(ctx context.Context, req *transport.TenantDEKDecryptRequest) (*transport.TenantDEKDecryptResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKDecrypt")
	}
	resp, err := c.Client.TenantDEKDecrypt(ctx, &pb.TenantDEKDecryptRequest{
		TenantId:   req.TenantID,
		KeyName:    req.KeyName,
		Ciphertext: req.Ciphertext,
		Aad:        req.AAD,
	})
	if err != nil {
		return nil, c.MapError("TenantDEKDecrypt", err)
	}
	return Decrypt(resp), nil
}

// Rewrap issues TenantDEKRewrap.
func (c Caller) Rewrap(ctx context.Context, req *transport.TenantDEKRewrapRequest) (*transport.TenantDEKRewrapResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKRewrap")
	}
	resp, err := c.Client.TenantDEKRewrap(ctx, &pb.TenantDEKRewrapRequest{
		TenantId:   req.TenantID,
		Ciphertext: req.Ciphertext,
		Aad:        req.AAD,
	})
	if err != nil {
		return nil, c.MapError("TenantDEKRewrap", err)
	}
	return Rewrap(resp), nil
}

// CreateKey issues TenantDEKCreateKey.
func (c Caller) CreateKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKKey, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKCreateKey")
	}
	resp, err := c.Client.TenantDEKCreateKey(ctx, &pb.TenantDEKKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName})
	if err != nil {
		return nil, c.MapError("TenantDEKCreateKey", err)
	}
	return Key(resp), nil
}

// ListKeys issues TenantDEKListKeys.
func (c Caller) ListKeys(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKListKeysResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKListKeys")
	}
	resp, err := c.Client.TenantDEKListKeys(ctx, &pb.TenantDEKRequest{TenantId: req.TenantID})
	if err != nil {
		return nil, c.MapError("TenantDEKListKeys", err)
	}
	return ListKeys(resp), nil
}

// DisableKey issues TenantDEKDisableKey.
func (c Caller) DisableKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKDisableKey")
	}
	resp, err := c.Client.TenantDEKDisableKey(ctx, &pb.TenantDEKKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName})
	if err != nil {
		return nil, c.MapError("TenantDEKDisableKey", err)
	}
	return Status(resp), nil
}

// DestroyKey issues TenantDEKDestroyKey.
func (c Caller) DestroyKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKDestroyKey")
	}
	resp, err := c.Client.TenantDEKDestroyKey(ctx, &pb.TenantDEKKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName})
	if err != nil {
		return nil, c.MapError("TenantDEKDestroyKey", err)
	}
	return Status(resp), nil
}

// RewrapKey issues TenantDEKRewrapKey.
func (c Caller) RewrapKey(ctx context.Context, req *transport.TenantDEKRewrapKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, nilRequest("TenantDEKRewrapKey")
	}
	resp, err := c.Client.TenantDEKRewrapKey(ctx, &pb.TenantDEKRewrapKeyRequest{TenantId: req.TenantID, KeyName: req.KeyName, Version: req.Version})
	if err != nil {
		return nil, c.MapError("TenantDEKRewrapKey", err)
	}
	return Status(resp), nil
}

// nilRequest is the error for a nil request struct.
func nilRequest(method string) error {
	return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
}
