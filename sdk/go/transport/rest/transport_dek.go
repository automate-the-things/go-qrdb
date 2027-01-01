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

package rest

import (
	"context"
	"net/url"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.DEKClient = (*Transport)(nil)

// DEKClient implementation over the /v1/dek routes served by
// pkg/api/rest/handlers_dek.go. Byte fields travel base64-encoded in JSON.

// TenantDEKStatus maps to GET /v1/dek/status.
func (t *Transport) TenantDEKStatus(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKStatus", Err: &transport.NilRequestError{}}
	}
	path := dekPath("/v1/dek/status", req.TenantID, req.KeyName)
	var resp transport.TenantDEKStatusResponse
	if err := t.getJSONDecode(ctx, "TenantDEKStatus", path, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRotate maps to POST /v1/dek/rotate.
func (t *Transport) TenantDEKRotate(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	var resp transport.TenantDEKStatusResponse
	if err := t.dekPost(ctx, "TenantDEKRotate", "/v1/dek/rotate", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRetire maps to POST /v1/dek/retire.
func (t *Transport) TenantDEKRetire(ctx context.Context, req *transport.TenantDEKRetireRequest) (*transport.TenantDEKStatusResponse, error) {
	var resp transport.TenantDEKStatusResponse
	if err := t.dekPost(ctx, "TenantDEKRetire", "/v1/dek/retire", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKEncrypt maps to POST /v1/dek/encrypt.
func (t *Transport) TenantDEKEncrypt(ctx context.Context, req *transport.TenantDEKEncryptRequest) (*transport.TenantDEKEncryptResponse, error) {
	var resp transport.TenantDEKEncryptResponse
	if err := t.dekPost(ctx, "TenantDEKEncrypt", "/v1/dek/encrypt", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKDecrypt maps to POST /v1/dek/decrypt.
func (t *Transport) TenantDEKDecrypt(ctx context.Context, req *transport.TenantDEKDecryptRequest) (*transport.TenantDEKDecryptResponse, error) {
	var resp transport.TenantDEKDecryptResponse
	if err := t.dekPost(ctx, "TenantDEKDecrypt", "/v1/dek/decrypt", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRewrap maps to POST /v1/dek/rewrap.
func (t *Transport) TenantDEKRewrap(ctx context.Context, req *transport.TenantDEKRewrapRequest) (*transport.TenantDEKRewrapResponse, error) {
	var resp transport.TenantDEKRewrapResponse
	if err := t.dekPost(ctx, "TenantDEKRewrap", "/v1/dek/rewrap", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKCreateKey maps to POST /v1/dek/keys/create.
func (t *Transport) TenantDEKCreateKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKKey, error) {
	var resp transport.TenantDEKKey
	if err := t.dekPost(ctx, "TenantDEKCreateKey", "/v1/dek/keys/create", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKListKeys maps to GET /v1/dek/keys.
func (t *Transport) TenantDEKListKeys(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKListKeysResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKListKeys", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKListKeysResponse
	if err := t.getJSONDecode(ctx, "TenantDEKListKeys", dekPath("/v1/dek/keys", req.TenantID, ""), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKDisableKey maps to POST /v1/dek/keys/disable.
func (t *Transport) TenantDEKDisableKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	var resp transport.TenantDEKStatusResponse
	if err := t.dekPost(ctx, "TenantDEKDisableKey", "/v1/dek/keys/disable", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKDestroyKey maps to POST /v1/dek/keys/destroy.
func (t *Transport) TenantDEKDestroyKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	var resp transport.TenantDEKStatusResponse
	if err := t.dekPost(ctx, "TenantDEKDestroyKey", "/v1/dek/keys/destroy", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRewrapKey maps to POST /v1/dek/rewrap-key.
func (t *Transport) TenantDEKRewrapKey(ctx context.Context, req *transport.TenantDEKRewrapKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	var resp transport.TenantDEKStatusResponse
	if err := t.dekPost(ctx, "TenantDEKRewrapKey", "/v1/dek/rewrap-key", req, req == nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// dekPath appends the optional tenant and key name to a keyring GET route.
func dekPath(route, tenantID, keyName string) string {
	query := url.Values{}
	if tenantID != "" {
		query.Set("tenant_id", tenantID)
	}
	if keyName != "" {
		query.Set("key_name", keyName)
	}
	if len(query) == 0 {
		return route
	}
	return route + "?" + query.Encode()
}

// dekPost posts a keyring request. isNil is the caller's nil check on its
// typed request, which an interface parameter cannot make.
func (t *Transport) dekPost(ctx context.Context, method, path string, req any, isNil bool, dest any) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if isNil {
		return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	return t.postJSONDecode(ctx, method, path, req, dest)
}
