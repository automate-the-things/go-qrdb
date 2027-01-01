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

// credentialCheck checks the transport is open and the request is set.
func (t *Transport) credentialCheck(method string, reqNil bool) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if reqNil {
		return &transport.RequestError{Method: method, Err: &nilRequestError{}}
	}
	return nil
}

// credentialNameCheck refuses a request that names no credential.
func credentialNameCheck(method, name string) error {
	if name == "" {
		return &transport.RequestError{Method: method, Err: &emptyCredentialNameError{}}
	}
	return nil
}

// CredentialSoftDelete marks a credential deleted and keeps its versions:
// POST /v1/credentials/{name}/soft-delete.
func (t *Transport) CredentialSoftDelete(ctx context.Context, req *transport.CredentialSoftDeleteRequest) error {
	const method = "CredentialSoftDelete"
	if err := t.credentialCheck(method, req == nil); err != nil {
		return err
	}
	if err := credentialNameCheck(method, req.Name); err != nil {
		return err
	}
	return notFoundError(t.postJSONNoContent(ctx, method, credentialPath(req.Name, "/soft-delete"), req))
}

// CredentialUndelete makes a soft-deleted credential live again:
// POST /v1/credentials/{name}/undelete.
func (t *Transport) CredentialUndelete(ctx context.Context, req *transport.CredentialUndeleteRequest) error {
	const method = "CredentialUndelete"
	if err := t.credentialCheck(method, req == nil); err != nil {
		return err
	}
	if err := credentialNameCheck(method, req.Name); err != nil {
		return err
	}
	return notFoundError(t.postJSONNoContent(ctx, method, credentialPath(req.Name, "/undelete"), req))
}

// CredentialDestroyVersions wipes the named versions, or every retained
// version when none is named: POST /v1/credentials/{name}/destroy.
func (t *Transport) CredentialDestroyVersions(ctx context.Context, req *transport.CredentialDestroyVersionsRequest) error {
	const method = "CredentialDestroyVersions"
	if err := t.credentialCheck(method, req == nil); err != nil {
		return err
	}
	if err := credentialNameCheck(method, req.Name); err != nil {
		return err
	}
	return notFoundError(t.postJSONNoContent(ctx, method, credentialPath(req.Name, "/destroy"), req))
}

// CredentialSetMetadata replaces a credential's metadata:
// PUT /v1/credentials/{name}/metadata.
func (t *Transport) CredentialSetMetadata(ctx context.Context, req *transport.CredentialSetMetadataRequest) error {
	const method = "CredentialSetMetadata"
	if err := t.credentialCheck(method, req == nil); err != nil {
		return err
	}
	if err := credentialNameCheck(method, req.Name); err != nil {
		return err
	}
	return notFoundError(t.putJSONDecode(ctx, method, credentialPath(req.Name, "/metadata"), req, nil))
}

// CredentialDescribe returns a credential's state without its value:
// GET /v1/credentials/{name}/describe.
func (t *Transport) CredentialDescribe(ctx context.Context, req *transport.CredentialDescribeRequest) (*transport.CredentialDescribeResponse, error) {
	const method = "CredentialDescribe"
	if err := t.credentialCheck(method, req == nil); err != nil {
		return nil, err
	}
	if err := credentialNameCheck(method, req.Name); err != nil {
		return nil, err
	}
	var resp transport.CredentialDescribeResponse
	if err := t.getJSONDecode(ctx, method, credentialPath(req.Name, "/describe"), &resp); err != nil {
		return nil, notFoundError(err)
	}
	return &resp, nil
}
