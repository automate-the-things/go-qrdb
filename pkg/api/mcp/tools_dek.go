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

package mcp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"strconv"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dekwire"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// dekTenantArg describes the optional tenant argument every keyring tool
// takes. The service refuses any tenant but the caller's own.
const dekTenantArg = "Optional. The caller's own tenant ID; any other tenant is refused."

// dekKeyNameArg describes the optional key name the status, rotate, encrypt,
// decrypt and rewrap-key tools take.
const dekKeyNameArg = "Optional. One of the caller's named keys; empty or absent means the tenant's default keyring."

// dekTools returns the MCP tool registrations for the tenant DEK keyring.
// Every result is the JSON body the REST transport returns, byte fields
// base64-encoded.
func dekTools(svc service.DEKServicer) []serverTool {
	return []serverTool{
		{Tool: toolDEKStatus(), Perm: permission.DEKStatus, Handler: handleDEKStatus(svc)},
		{Tool: toolDEKRotate(), Perm: permission.DEKRotate, Handler: handleDEKRotate(svc)},
		{Tool: toolDEKRetire(), Perm: permission.DEKRetire, Handler: handleDEKRetire(svc)},
		{Tool: toolDEKEncrypt(), Perm: permission.DEKEncrypt, Handler: handleDEKEncrypt(svc)},
		{Tool: toolDEKDecrypt(), Perm: permission.DEKDecrypt, Handler: handleDEKDecrypt(svc)},
		{Tool: toolDEKRewrap(), Perm: permission.DEKRewrap, Handler: handleDEKRewrap(svc)},
		{Tool: toolDEKCreateKey(), Perm: permission.DEKCreate, Handler: handleDEKCreateKey(svc)},
		{Tool: toolDEKListKeys(), Perm: permission.DEKList, Handler: handleDEKListKeys(svc)},
		{Tool: toolDEKDisableKey(), Perm: permission.DEKDisable, Handler: handleDEKDisableKey(svc)},
		{Tool: toolDEKDestroyKey(), Perm: permission.DEKDestroy, Handler: handleDEKDestroyKey(svc)},
		{Tool: toolDEKRewrapKey(), Perm: permission.DEKRewrapKey, Handler: handleDEKRewrapKey(svc)},
	}
}

func toolDEKStatus() mcp.Tool {
	return mcp.NewTool("qrdb_dek_status",
		mcp.WithDescription("Report the versions of the caller's tenant DEK keyring, or of one of its named keys. Never returns key material."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Description(dekKeyNameArg)),
	)
}

func handleDEKStatus(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		st, err := svc.Status(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_status", Err: err}
		}
		return toolJSONResult("qrdb_dek_status", dekwire.Status(st))
	}
}

func toolDEKRotate() mcp.Tool {
	return mcp.NewTool("qrdb_dek_rotate",
		mcp.WithDescription("Add a version to the tenant DEK keyring, or to one of its named keys, and make it current. Earlier versions keep decrypting until retired."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Description(dekKeyNameArg)),
	)
}

func handleDEKRotate(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		st, err := svc.Rotate(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_rotate", Err: err}
		}
		return toolJSONResult("qrdb_dek_rotate", dekwire.Status(st))
	}
}

func toolDEKRetire() mcp.Tool {
	return mcp.NewTool("qrdb_dek_retire",
		mcp.WithDescription("Destroy an old tenant DEK version. The current version is refused. Rewrap every ciphertext under the version first: retirement is irreversible."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithNumber("version", mcp.Required(), mcp.Description("The key version to retire.")),
	)
}

func handleDEKRetire(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		st, err := svc.Retire(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseUInt64(req, "version", 0))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_retire", Err: err}
		}
		return toolJSONResult("qrdb_dek_retire", dekwire.Status(st))
	}
}

func toolDEKEncrypt() mcp.Tool {
	return mcp.NewTool("qrdb_dek_encrypt",
		mcp.WithDescription("Encrypt data under the current version of the caller's tenant DEK keyring, or of one of its named keys. The key never leaves the server."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Description(dekKeyNameArg)),
		mcp.WithString("plaintext", mcp.Required(), mcp.Description("The data to encrypt, base64-encoded (RFC 4648).")),
		mcp.WithString("aad", mcp.Description("Optional associated data, base64-encoded. It must be presented unchanged to decrypt and rewrap.")),
	)
}

func handleDEKEncrypt(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		plaintext, aad, failure := dekDataArgs(req, "plaintext")
		if failure != nil {
			return failure, nil
		}
		sealed, err := svc.Encrypt(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""), plaintext, aad)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_encrypt", Err: err}
		}
		return toolJSONResult("qrdb_dek_encrypt", dekwire.Encrypt(sealed))
	}
}

func toolDEKDecrypt() mcp.Tool {
	return mcp.NewTool("qrdb_dek_decrypt",
		mcp.WithDescription("Decrypt a ciphertext produced by qrdb_dek_encrypt or qrdb_dek_rewrap for the caller's tenant, under the key it was sealed with."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Description(dekKeyNameArg)),
		mcp.WithString("ciphertext", mcp.Required(), mcp.Description("The ciphertext, base64-encoded.")),
		mcp.WithString("aad", mcp.Description("The associated data given at encryption, base64-encoded.")),
	)
}

func handleDEKDecrypt(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ciphertext, aad, failure := dekDataArgs(req, "ciphertext")
		if failure != nil {
			return failure, nil
		}
		opened, err := svc.Decrypt(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""), ciphertext, aad)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_decrypt", Err: err}
		}
		return toolJSONResult("qrdb_dek_decrypt", dekwire.Decrypt(opened))
	}
}

func toolDEKRewrap() mcp.Tool {
	return mcp.NewTool("qrdb_dek_rewrap",
		mcp.WithDescription("Re-encrypt a ciphertext under the caller's current tenant DEK version without returning its plaintext."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("ciphertext", mcp.Required(), mcp.Description("The ciphertext, base64-encoded.")),
		mcp.WithString("aad", mcp.Description("The associated data given at encryption, base64-encoded.")),
	)
}

func handleDEKRewrap(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ciphertext, aad, failure := dekDataArgs(req, "ciphertext")
		if failure != nil {
			return failure, nil
		}
		rw, err := svc.Rewrap(ctx, mcp.ParseString(req, "tenant_id", ""), ciphertext, aad)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_rewrap", Err: err}
		}
		return toolJSONResult("qrdb_dek_rewrap", dekwire.Rewrap(rw))
	}
}

func toolDEKCreateKey() mcp.Tool {
	return mcp.NewTool("qrdb_dek_create_key",
		mcp.WithDescription("Create a named tenant DEK at version 1, beside the tenant's default keyring. A taken name is refused. Never returns key material."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Required(), mcp.Description("The key's name: 1 to 128 bytes of [A-Za-z0-9._-], starting with a letter or digit.")),
	)
}

func handleDEKCreateKey(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		st, err := svc.CreateKey(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_create_key", Err: err}
		}
		return toolJSONResult("qrdb_dek_create_key", dekwire.Key(dekwire.KeyInfoOf(st)))
	}
}

func toolDEKListKeys() mcp.Tool {
	return mcp.NewTool("qrdb_dek_list_keys",
		mcp.WithDescription("List the caller's named tenant DEKs, sorted by name. The default keyring is not listed. Never returns key material."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
	)
}

func handleDEKListKeys(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		keys, err := svc.ListKeys(ctx, mcp.ParseString(req, "tenant_id", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_list_keys", Err: err}
		}
		return toolJSONResult("qrdb_dek_list_keys", dekwire.ListKeys(keys))
	}
}

func toolDEKDisableKey() mcp.Tool {
	return mcp.NewTool("qrdb_dek_disable_key",
		mcp.WithDescription("Disable one of the caller's named tenant DEKs. Encrypt, decrypt and rotate under its name are refused from then on; there is no enable. Never returns key material."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Required(), mcp.Description("The named key to disable.")),
	)
}

func handleDEKDisableKey(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		st, err := svc.DisableKey(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_disable_key", Err: err}
		}
		return toolJSONResult("qrdb_dek_disable_key", dekwire.Status(st))
	}
}

func toolDEKDestroyKey() mcp.Tool {
	return mcp.NewTool("qrdb_dek_destroy_key",
		mcp.WithDescription("Destroy every version of one of the caller's named tenant DEKs. Irreversible: nothing it encrypted can be decrypted again, and the name stays taken. Never returns key material."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Required(), mcp.Description("The named key to destroy.")),
	)
}

func handleDEKDestroyKey(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		st, err := svc.DestroyKey(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_destroy_key", Err: err}
		}
		return toolJSONResult("qrdb_dek_destroy_key", dekwire.Status(st))
	}
}

func toolDEKRewrapKey() mcp.Tool {
	return mcp.NewTool("qrdb_dek_rewrap_key",
		mcp.WithDescription("Wrap the key of one tenant DEK version again under the currently configured wrapping key. The key does not change: everything it encrypted still decrypts. Fails, changing nothing, if the key changed meanwhile. Never returns key material."),
		mcp.WithString("tenant_id", mcp.Description(dekTenantArg)),
		mcp.WithString("key_name", mcp.Description(dekKeyNameArg)),
		mcp.WithNumber("version", mcp.Required(), mcp.Description("The key version to wrap again.")),
	)
}

func handleDEKRewrapKey(svc service.DEKServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		version, err := parseRewrapVersion(req)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_rewrap_key", Err: err}
		}
		st, err := svc.RewrapKey(ctx, mcp.ParseString(req, "tenant_id", ""), mcp.ParseString(req, "key_name", ""), version)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_dek_rewrap_key", Err: err}
		}
		return toolJSONResult("qrdb_dek_rewrap_key", dekwire.Status(st))
	}
}

// parseRewrapVersion returns the "version" argument, refusing anything but a
// positive whole number below 2^53. The number is read as the literal the
// caller sent and checked at its exact value: decoded to float64 first, a
// fraction such as 1.0000000000000001 would already be 1, and above 2^53 two
// versions are the same float64. mcp.ParseUInt64 would round a fraction down
// and select a version the caller did not name.
func parseRewrapVersion(req mcp.CallToolRequest) (uint64, error) {
	missing := &dek.InvalidInputError{Op: "RewrapKey", Field: "version"}
	refused := &dek.InvalidInputError{Op: "RewrapKey", Field: "version", Reason: "must be a positive whole number below 2^53"}
	var raw any
	if len(req.Params.RawArguments) > 0 {
		// The arguments as the caller sent them, the number kept as its
		// literal: decoded to float64 first, 1.0000000000000001 is already 1.
		var args map[string]json.RawMessage
		if err := json.Unmarshal(req.Params.RawArguments, &args); err != nil {
			return 0, refused
		}
		tok, ok := args["version"]
		if !ok {
			return 0, missing
		}
		dec := json.NewDecoder(bytes.NewReader(tok))
		dec.UseNumber()
		if err := dec.Decode(&raw); err != nil {
			return 0, refused
		}
	} else {
		raw = req.GetArguments()["version"]
	}
	var literal string
	switch v := raw.(type) {
	case nil:
		return 0, missing
	case json.Number:
		literal = v.String()
	case float64: // a request built in process: the value it holds, exactly
		literal = strconv.FormatFloat(v, 'g', -1, 64)
	case int:
		literal = strconv.Itoa(v)
	default:
		return 0, refused
	}
	n, ok := exactWholeNumber(literal)
	if !ok || n.Sign() <= 0 || n.Cmp(rewrapVersionLimit) >= 0 {
		return 0, refused
	}
	return n.Uint64(), nil
}

// rewrapVersionLimit is the bound on a rewrap version: 2^53, below which a
// JSON client that holds numbers as float64 names every version exactly.
var rewrapVersionLimit = new(big.Int).Lsh(big.NewInt(1), 53)

// exactWholeNumber is the exact value of a JSON number literal, when that
// value is a whole number. A literal whose exponent is beyond +-100 is not
// read: it is no version (a literal of at most 64 characters with such an
// exponent is below 1 or above 2^53), and reading it exactly would cost
// time and memory in its size.
func exactWholeNumber(literal string) (*big.Int, bool) {
	if len(literal) > 64 {
		return nil, false
	}
	if i := strings.IndexAny(literal, "eE"); i >= 0 {
		exp, err := strconv.Atoi(literal[i+1:])
		if err != nil || exp > 100 || exp < -100 {
			return nil, false
		}
	}
	r, ok := new(big.Rat).SetString(literal)
	if !ok || !r.IsInt() {
		return nil, false
	}
	return r.Num(), true
}

// dekDataArgs decodes the required base64 data argument named field and the
// optional base64 "aad". A non-nil result is the tool error to return.
func dekDataArgs(req mcp.CallToolRequest, field string) (data, aad []byte, failure *mcp.CallToolResult) {
	// Presence, not emptiness, is what is required: "" is the base64 form
	// of an empty value, which the other transports accept too.
	raw, present := req.GetArguments()[field].(string)
	if !present {
		return nil, nil, mcp.NewToolResultError((&RequiredParameterError{Parameter: field}).Error())
	}
	data, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, nil, mcp.NewToolResultError((&ValueDecodeError{Field: field, Err: err}).Error())
	}
	if rawAAD := mcp.ParseString(req, "aad", ""); rawAAD != "" {
		aad, err = base64.StdEncoding.DecodeString(rawAAD)
		if err != nil {
			return nil, nil, mcp.NewToolResultError((&ValueDecodeError{Field: "aad", Err: err}).Error())
		}
	}
	return data, aad, nil
}

// toolJSONResult renders a response as the tool's JSON text result.
func toolJSONResult(tool string, v any) (*mcp.CallToolResult, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}
