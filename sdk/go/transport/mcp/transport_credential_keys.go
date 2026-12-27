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
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// noToolArgs is the argument set of a tool that takes none.
func noToolArgs() map[string]any { return map[string]any{} }

// RewrapCredentialKey wraps the credential data key again for the member that
// serves the call.
func (t *Transport) RewrapCredentialKey(ctx context.Context) error {
	_, err := t.credentialLifecycleTool(ctx, "RewrapCredentialKey", "qrdb_credential_rewrap_key", false, noToolArgs)
	return err
}

// CredentialKeyStatus returns the wrapper name and time of every wrapping.
func (t *Transport) CredentialKeyStatus(ctx context.Context) (*transport.CredentialKeyStatusResponse, error) {
	const method = "CredentialKeyStatus"
	text, err := t.credentialLifecycleTool(ctx, method, "qrdb_credential_key_status", false, noToolArgs)
	if err != nil {
		return nil, err
	}
	var resp transport.CredentialKeyStatusResponse
	if jsonErr := json.Unmarshal([]byte(text), &resp); jsonErr != nil {
		return nil, &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: jsonErr}}
	}
	return &resp, nil
}
