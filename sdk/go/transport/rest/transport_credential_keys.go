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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// RewrapCredentialKey wraps the credential data key again for the member that
// serves the call: POST /v1/credentials/rewrap-key.
func (t *Transport) RewrapCredentialKey(ctx context.Context) error {
	const method = "RewrapCredentialKey"
	if err := t.credentialCheck(method, false); err != nil {
		return err
	}
	return t.postJSONNoContent(ctx, method, "/v1/credentials/rewrap-key", struct{}{})
}

// CredentialKeyStatus returns the wrapper name and time of every wrapping:
// GET /v1/credentials/key-status.
func (t *Transport) CredentialKeyStatus(ctx context.Context) (*transport.CredentialKeyStatusResponse, error) {
	const method = "CredentialKeyStatus"
	if err := t.credentialCheck(method, false); err != nil {
		return nil, err
	}
	var resp transport.CredentialKeyStatusResponse
	if err := t.getJSONDecode(ctx, method, "/v1/credentials/key-status", &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}
