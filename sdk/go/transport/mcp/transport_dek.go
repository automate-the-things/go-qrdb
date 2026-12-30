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
	"context"
	"encoding/base64"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.DEKClient = (*Transport)(nil)

// DEKClient implementation over the qrdb_dek_* tools served by
// pkg/api/mcp/tools_dek.go. Byte arguments are base64-encoded; each tool
// answers with the same JSON body the REST transport returns.

// TenantDEKStatus calls qrdb_dek_status.
func (t *Transport) TenantDEKStatus(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKStatus", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKStatusResponse
	if err := t.jsonTool(ctx, "TenantDEKStatus", "qrdb_dek_status", dekKeyArgs(req.TenantID, req.KeyName), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRotate calls qrdb_dek_rotate.
func (t *Transport) TenantDEKRotate(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKRotate", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKStatusResponse
	if err := t.jsonTool(ctx, "TenantDEKRotate", "qrdb_dek_rotate", dekKeyArgs(req.TenantID, req.KeyName), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRetire calls qrdb_dek_retire.
func (t *Transport) TenantDEKRetire(ctx context.Context, req *transport.TenantDEKRetireRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKRetire", Err: &transport.NilRequestError{}}
	}
	args := tenantArgs(req.TenantID)
	args["version"] = req.Version
	var resp transport.TenantDEKStatusResponse
	if err := t.jsonTool(ctx, "TenantDEKRetire", "qrdb_dek_retire", args, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKEncrypt calls qrdb_dek_encrypt.
func (t *Transport) TenantDEKEncrypt(ctx context.Context, req *transport.TenantDEKEncryptRequest) (*transport.TenantDEKEncryptResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKEncrypt", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKEncryptResponse
	if err := t.jsonTool(ctx, "TenantDEKEncrypt", "qrdb_dek_encrypt", dekDataArgs(req.TenantID, req.KeyName, "plaintext", req.Plaintext, req.AAD), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKDecrypt calls qrdb_dek_decrypt.
func (t *Transport) TenantDEKDecrypt(ctx context.Context, req *transport.TenantDEKDecryptRequest) (*transport.TenantDEKDecryptResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKDecrypt", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKDecryptResponse
	if err := t.jsonTool(ctx, "TenantDEKDecrypt", "qrdb_dek_decrypt", dekDataArgs(req.TenantID, req.KeyName, "ciphertext", req.Ciphertext, req.AAD), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRewrap calls qrdb_dek_rewrap.
func (t *Transport) TenantDEKRewrap(ctx context.Context, req *transport.TenantDEKRewrapRequest) (*transport.TenantDEKRewrapResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKRewrap", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKRewrapResponse
	if err := t.jsonTool(ctx, "TenantDEKRewrap", "qrdb_dek_rewrap", dekDataArgs(req.TenantID, "", "ciphertext", req.Ciphertext, req.AAD), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKCreateKey calls qrdb_dek_create_key.
func (t *Transport) TenantDEKCreateKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKKey, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKCreateKey", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKKey
	if err := t.jsonTool(ctx, "TenantDEKCreateKey", "qrdb_dek_create_key", dekKeyArgs(req.TenantID, req.KeyName), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKListKeys calls qrdb_dek_list_keys.
func (t *Transport) TenantDEKListKeys(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKListKeysResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKListKeys", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKListKeysResponse
	if err := t.jsonTool(ctx, "TenantDEKListKeys", "qrdb_dek_list_keys", tenantArgs(req.TenantID), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKDisableKey calls qrdb_dek_disable_key.
func (t *Transport) TenantDEKDisableKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKDisableKey", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKStatusResponse
	if err := t.jsonTool(ctx, "TenantDEKDisableKey", "qrdb_dek_disable_key", dekKeyArgs(req.TenantID, req.KeyName), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKDestroyKey calls qrdb_dek_destroy_key.
func (t *Transport) TenantDEKDestroyKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKDestroyKey", Err: &transport.NilRequestError{}}
	}
	var resp transport.TenantDEKStatusResponse
	if err := t.jsonTool(ctx, "TenantDEKDestroyKey", "qrdb_dek_destroy_key", dekKeyArgs(req.TenantID, req.KeyName), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantDEKRewrapKey calls qrdb_dek_rewrap_key.
func (t *Transport) TenantDEKRewrapKey(ctx context.Context, req *transport.TenantDEKRewrapKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantDEKRewrapKey", Err: &transport.NilRequestError{}}
	}
	args := dekKeyArgs(req.TenantID, req.KeyName)
	args["version"] = req.Version
	var resp transport.TenantDEKStatusResponse
	if err := t.jsonTool(ctx, "TenantDEKRewrapKey", "qrdb_dek_rewrap_key", args, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// jsonTool calls a tool answering with a JSON body (the keyring and ABAC
// policy tools) and decodes that body into dest.
func (t *Transport) jsonTool(ctx context.Context, method, tool string, args map[string]any, dest any) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	text, err := t.callTool(ctx, tool, args)
	if err != nil {
		return &transport.RequestError{Method: method, Err: err}
	}
	if err := json.Unmarshal([]byte(text), dest); err != nil {
		return &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: err}}
	}
	return nil
}

// tenantArgs returns the tool arguments carrying the optional tenant.
func tenantArgs(tenantID string) map[string]any {
	args := map[string]any{}
	if tenantID != "" {
		args["tenant_id"] = tenantID
	}
	return args
}

// dekKeyArgs returns the tool arguments carrying the optional tenant and the
// optional named key.
func dekKeyArgs(tenantID, keyName string) map[string]any {
	args := tenantArgs(tenantID)
	if keyName != "" {
		args["key_name"] = keyName
	}
	return args
}

// dekDataArgs returns the tool arguments for a data-carrying keyring tool.
func dekDataArgs(tenantID, keyName, field string, data, aad []byte) map[string]any {
	args := dekKeyArgs(tenantID, keyName)
	args[field] = base64.StdEncoding.EncodeToString(data)
	if len(aad) > 0 {
		args["aad"] = base64.StdEncoding.EncodeToString(aad)
	}
	return args
}
