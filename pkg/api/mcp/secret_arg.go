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
	"context"
	"encoding/base64"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// secretB64Suffix names the base64 sibling of a secret-bearing argument:
// "secret" travels as "secret" (text) or "secret_b64" (base64). It is the
// <name>_b64 convention the user auth-factor tools' credential_b64 set.
const secretB64Suffix = "_b64"

// secretArg reads a secret-bearing MCP tool argument as wipeable bytes.
//
// The argument has two forms. name carries a UTF-8 secret as text. name_b64
// carries the same secret as standard base64 (RFC 4648 §4, padded), the only
// form in which arbitrary bytes survive: a JSON string cannot carry invalid
// UTF-8, and an encoder replaces it with U+FFFD rather than refusing it. A
// caller sends one form or neither; sending both is refused with
// *SecretArgumentConflictError, never resolved in favour of either, and a
// name_b64 that is not valid base64 is refused with *ValueDecodeError.
//
// This is the ONE place in this package where a secret crosses from a Go
// string into bytes, and it is deliberately a single function so the residue
// is auditable rather than scattered.
//
// The residue: an MCP tool argument is a JSON string, and the JSON-RPC decode
// that produces it runs before any qrdb code does. The decoder hands back
// a Go string, which is immutable and therefore CANNOT be zeroized; that copy
// lives on the heap until the collector happens to reuse the page. Nothing
// this package can do removes it, because the tool schema is the agent-facing
// contract and the decoder owns the string.
//
// What this function does buy: everything downstream of it — the service
// layer, pkg/seal, the sealing strategies — takes wipeable bytes, and every
// caller here wipes what it gets back. So the residue is bounded to the one
// decoder string on this one transport. Every other transport in the stack
// (REST, gRPC, QUIC, Unix, embedded) carries the barrier credential as bytes
// end to end and has no residue at all.
//
// Returns nil for an absent or empty argument in either form, matching the
// "empty secret is the none strategy" convention the barrier tools rely on.
// The decoder string residue below applies to both forms alike (name_b64's
// string is the secret, encoded); the decoded bytes are the caller's to wipe.
//
// Either form present with a value that is not a JSON string is refused with
// *ToolArgumentError before anything is decoded (see stringArg).
func secretArg(req mcp.CallToolRequest, name string) ([]byte, error) {
	b64Name := name + secretB64Suffix
	s, hasText, err := stringArg(req, name)
	if err != nil {
		return nil, err
	}
	encoded, hasB64, err := stringArg(req, b64Name)
	if err != nil {
		return nil, err
	}
	if hasText && hasB64 {
		return nil, &SecretArgumentConflictError{Argument: name}
	}
	if hasB64 {
		b, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			secure.Wipe(b)
			return nil, &ValueDecodeError{Field: b64Name, Err: err}
		}
		if len(b) == 0 {
			return nil, nil
		}
		return b, nil
	}
	if s == "" {
		return nil, nil
	}
	return []byte(s), nil
}

// stringArg reads a string-typed tool argument, reporting whether it was
// present. A present value that is not a JSON string — an array, object,
// number, boolean or null — is refused with *ToolArgumentError.
//
// It exists because mcp.ParseString coerces instead of refusing: a number or
// boolean becomes its text, and an array or object becomes "". For a secret,
// a PIN or a credential that coercion is a security defect, not a
// convenience — "" means "no secret", so a malformed PIN would read as an
// absent one and an initialization would go ahead without it. Every
// secret-, PIN- or credential-bearing argument in this package is read
// through this function rather than mcp.ParseString.
func stringArg(req mcp.CallToolRequest, name string) (value string, present bool, err error) {
	raw, present := req.GetArguments()[name]
	if !present {
		return "", false, nil
	}
	s, ok := raw.(string)
	if !ok {
		return "", true, &ToolArgumentError{Argument: name, Reason: "must be a string"}
	}
	return s, true, nil
}

// isSecretArgKey reports whether key names one of names in either secret
// form, name or name_b64, in any case. encoding/json matches an object key
// to a struct field case-insensitively (Unicode simple folding, the folding
// strings.EqualFold applies), so "SO_PIN" or "So_Pin_B64" would reach a
// so_pin field through a struct decode as surely as "so_pin" does.
func isSecretArgKey(key string, names ...string) bool {
	for _, name := range names {
		if strings.EqualFold(key, name) || strings.EqualFold(key, name+secretB64Suffix) {
			return true
		}
	}
	return false
}

// argsWithoutSecrets returns a shallow copy of args without every key
// isSecretArgKey matches against names, for a struct decode that must never
// see a secret: the secrets are read through secretArg alone.
func argsWithoutSecrets(args map[string]any, names ...string) map[string]any {
	out := make(map[string]any, len(args))
	for k, v := range args {
		if !isSecretArgKey(k, names...) {
			out[k] = v
		}
	}
	return out
}

// deleteSecretArgs removes from args, in place, every key isSecretArgKey
// matches against names, so nothing that later reads the request's
// arguments finds the secret in any form or case.
func deleteSecretArgs(args map[string]any, names ...string) {
	for k := range args {
		if isSecretArgKey(k, names...) {
			delete(args, k)
		}
	}
}

// pinArg reads a PIN argument through secretArg, so a PIN travels in the
// same two forms a barrier secret does, and seals it into the
// *secure.Secret the services take (QR-3a (c), ruling 1888). secure.NewSecret wipes
// the decoded bytes on every path and wipePIN runs on them again on return,
// so no Go string copy of the PIN is made here; an absent or empty PIN is
// nil. Once read, both forms of name, in every case, are removed from the
// request's arguments. The caller destroys the Secret.
func pinArg(ctx context.Context, req mcp.CallToolRequest, name string) (*secure.Secret, error) {
	b, err := secretArg(req, name)
	deleteSecretArgs(req.GetArguments(), name)
	if err != nil {
		return nil, err
	}
	defer wipePIN(b)
	if len(b) == 0 {
		return nil, nil
	}
	return secure.NewSecret(ctx, b)
}

// initializePINArgs reads the optional so_pin and user_pin arguments the
// initializing tools provision into the PIN backend. The caller destroys
// both Secrets; on an error neither is returned.
func initializePINArgs(ctx context.Context, req mcp.CallToolRequest) (soPIN, userPIN *secure.Secret, err error) {
	if soPIN, err = pinArg(ctx, req, "so_pin"); err != nil {
		return nil, nil, err
	}
	if userPIN, err = pinArg(ctx, req, "user_pin"); err != nil {
		soPIN.Destroy()
		return nil, nil, err
	}
	return soPIN, userPIN, nil
}

// withSecretArg declares a secret-bearing argument in both of the forms
// secretArg reads: name, the text form, and name_b64, its standard base64
// sibling. Every secret argument is declared through it, so the two forms
// and their descriptions cannot drift apart from tool to tool.
func withSecretArg(name, description string) mcp.ToolOption {
	text := mcp.WithString(name,
		mcp.Description(description+" Text form, for a UTF-8 secret; mutually exclusive with "+name+secretB64Suffix+"."),
	)
	b64 := mcp.WithString(name+secretB64Suffix,
		mcp.Description("The same value as "+name+", standard base64 (RFC 4648 §4, padded), so arbitrary bytes travel losslessly. Mutually exclusive with "+name+"."),
	)
	return func(t *mcp.Tool) {
		text(t)
		b64(t)
	}
}
