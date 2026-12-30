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

package unix

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dekconv"
)

// Compile-time interface assertion.
var _ transport.DEKClient = (*Transport)(nil)

// DEKClient implementation: the QRDBService TenantDEK* RPCs over the Unix socket, issued
// through the dekconv.Caller the gRPC and Unix transports share. The server
// handlers live in pkg/api/grpc/service_dek.go.

// dek returns the shared RPC caller over this transport's client.
func (t *Transport) dek() dekconv.Caller {
	return dekconv.Caller{Client: t.client, MapError: mapGRPCError}
}

// TenantDEKStatus returns the caller's keyring versions.
func (t *Transport) TenantDEKStatus(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().Status(ctx, req)
}

// TenantDEKRotate adds a key version and makes it current.
func (t *Transport) TenantDEKRotate(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().Rotate(ctx, req)
}

// TenantDEKRetire destroys an old key version.
func (t *Transport) TenantDEKRetire(ctx context.Context, req *transport.TenantDEKRetireRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().Retire(ctx, req)
}

// TenantDEKEncrypt seals plaintext under the current key version.
func (t *Transport) TenantDEKEncrypt(ctx context.Context, req *transport.TenantDEKEncryptRequest) (*transport.TenantDEKEncryptResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().Encrypt(ctx, req)
}

// TenantDEKDecrypt opens a ciphertext sealed for the caller's tenant.
func (t *Transport) TenantDEKDecrypt(ctx context.Context, req *transport.TenantDEKDecryptRequest) (*transport.TenantDEKDecryptResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().Decrypt(ctx, req)
}

// TenantDEKRewrap re-seals a ciphertext under the current key version.
func (t *Transport) TenantDEKRewrap(ctx context.Context, req *transport.TenantDEKRewrapRequest) (*transport.TenantDEKRewrapResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().Rewrap(ctx, req)
}

// TenantDEKCreateKey creates a named key at version 1. The result names the key; it
// carries no key material.
func (t *Transport) TenantDEKCreateKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKKey, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().CreateKey(ctx, req)
}

// TenantDEKListKeys lists the caller's named keys, sorted by name.
func (t *Transport) TenantDEKListKeys(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKListKeysResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().ListKeys(ctx, req)
}

// TenantDEKDisableKey disables a named key: encrypt, decrypt and rotate under
// its name are refused from then on.
func (t *Transport) TenantDEKDisableKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().DisableKey(ctx, req)
}

// TenantDEKDestroyKey destroys the key of every version of a named key. The
// name stays taken and the result is the tombstone's status.
func (t *Transport) TenantDEKDestroyKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().DestroyKey(ctx, req)
}

// TenantDEKRewrapKey wraps the key of one version again under the currently
// configured wrapping key. The key itself does not change.
func (t *Transport) TenantDEKRewrapKey(ctx context.Context, req *transport.TenantDEKRewrapKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.dek().RewrapKey(ctx, req)
}
