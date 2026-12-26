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

// credentialLifecycleTool checks the transport is open and req is set, then
// calls tool with args and returns its text.
func (t *Transport) credentialLifecycleTool(ctx context.Context, method, tool string, reqNil bool, args func() map[string]any) (string, error) {
	if t.closed.Load() {
		return "", &transport.ClosedError{}
	}
	if reqNil {
		return "", &transport.RequestError{Method: method, Err: &nilRequestError{Method: method}}
	}
	text, err := t.callTool(ctx, tool, args())
	if err != nil {
		return "", &transport.RequestError{Method: method, Err: err}
	}
	return text, nil
}

// CredentialSoftDelete marks a credential deleted and keeps its versions.
func (t *Transport) CredentialSoftDelete(ctx context.Context, req *transport.CredentialSoftDeleteRequest) error {
	_, err := t.credentialLifecycleTool(ctx, "CredentialSoftDelete", "qrdb_credential_soft_delete", req == nil, func() map[string]any {
		return map[string]any{"name": req.Name}
	})
	return err
}

// CredentialUndelete makes a soft-deleted credential live again.
func (t *Transport) CredentialUndelete(ctx context.Context, req *transport.CredentialUndeleteRequest) error {
	_, err := t.credentialLifecycleTool(ctx, "CredentialUndelete", "qrdb_credential_undelete", req == nil, func() map[string]any {
		return map[string]any{"name": req.Name}
	})
	return err
}

// CredentialDestroyVersions wipes the named versions, or every retained
// version when none is named.
func (t *Transport) CredentialDestroyVersions(ctx context.Context, req *transport.CredentialDestroyVersionsRequest) error {
	_, err := t.credentialLifecycleTool(ctx, "CredentialDestroyVersions", "qrdb_credential_destroy_versions", req == nil, func() map[string]any {
		args := map[string]any{"name": req.Name}
		if len(req.Versions) > 0 {
			args["versions"] = req.Versions
		}
		return args
	})
	return err
}

// CredentialSetMetadata replaces a credential's metadata.
func (t *Transport) CredentialSetMetadata(ctx context.Context, req *transport.CredentialSetMetadataRequest) error {
	_, err := t.credentialLifecycleTool(ctx, "CredentialSetMetadata", "qrdb_credential_set_metadata", req == nil, func() map[string]any {
		md := req.Metadata
		if md == nil {
			md = map[string]string{}
		}
		return map[string]any{"name": req.Name, "metadata": md}
	})
	return err
}

// CredentialDescribe returns a credential's state without its value.
func (t *Transport) CredentialDescribe(ctx context.Context, req *transport.CredentialDescribeRequest) (*transport.CredentialDescribeResponse, error) {
	text, err := t.credentialLifecycleTool(ctx, "CredentialDescribe", "qrdb_credential_describe", req == nil, func() map[string]any {
		return map[string]any{"name": req.Name}
	})
	if err != nil {
		return nil, err
	}
	var resp transport.CredentialDescribeResponse
	if jsonErr := json.Unmarshal([]byte(text), &resp); jsonErr != nil {
		return nil, &transport.RequestError{Method: "CredentialDescribe", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return &resp, nil
}
