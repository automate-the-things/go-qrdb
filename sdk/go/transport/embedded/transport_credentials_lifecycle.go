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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// credentialLifecycle admits and authorizes method, then returns the
// lifecycle surface of the injected CredentialServicer.
func (t *Transport) credentialLifecycle(ctx context.Context, method string, reqNil bool) (context.Context, service.CredentialLifecycleServicer, error) {
	ctx, err := t.admit(ctx, method)
	if err != nil {
		return ctx, nil, err
	}
	if err := t.authorize(ctx, method); err != nil {
		return ctx, nil, err
	}
	if t.credentialSvc == nil {
		return ctx, nil, &NilServiceError{Service: "CredentialServicer"}
	}
	if reqNil {
		return ctx, nil, &NilRequestError{Method: method}
	}
	lc, err := service.CredentialLifecycle(t.credentialSvc)
	if err != nil {
		return ctx, nil, err
	}
	return ctx, lc, nil
}

// CredentialSoftDelete marks a credential deleted and keeps its versions.
func (t *Transport) CredentialSoftDelete(ctx context.Context, req *transport.CredentialSoftDeleteRequest) error {
	ctx, lc, err := t.credentialLifecycle(ctx, "CredentialSoftDelete", req == nil)
	if err != nil {
		return err
	}
	return lc.CredentialSoftDelete(ctx, req.Name)
}

// CredentialUndelete makes a soft-deleted credential live again.
func (t *Transport) CredentialUndelete(ctx context.Context, req *transport.CredentialUndeleteRequest) error {
	ctx, lc, err := t.credentialLifecycle(ctx, "CredentialUndelete", req == nil)
	if err != nil {
		return err
	}
	return lc.CredentialUndelete(ctx, req.Name)
}

// CredentialDestroyVersions wipes the named versions, or every retained
// version when none is named.
func (t *Transport) CredentialDestroyVersions(ctx context.Context, req *transport.CredentialDestroyVersionsRequest) error {
	ctx, lc, err := t.credentialLifecycle(ctx, "CredentialDestroyVersions", req == nil)
	if err != nil {
		return err
	}
	return lc.CredentialDestroyVersions(ctx, req.Name, req.Versions...)
}

// CredentialSetMetadata replaces a credential's metadata.
func (t *Transport) CredentialSetMetadata(ctx context.Context, req *transport.CredentialSetMetadataRequest) error {
	ctx, lc, err := t.credentialLifecycle(ctx, "CredentialSetMetadata", req == nil)
	if err != nil {
		return err
	}
	return lc.CredentialSetMetadata(ctx, req.Name, req.Metadata)
}

// CredentialDescribe returns a credential's state without its value.
func (t *Transport) CredentialDescribe(ctx context.Context, req *transport.CredentialDescribeRequest) (*transport.CredentialDescribeResponse, error) {
	ctx, lc, err := t.credentialLifecycle(ctx, "CredentialDescribe", req == nil)
	if err != nil {
		return nil, err
	}
	info, err := lc.CredentialDescribe(ctx, req.Name)
	if err != nil {
		return nil, err
	}
	var deletedAt int64
	if !info.DeletedAt.IsZero() {
		deletedAt = info.DeletedAt.UnixNano()
	}
	return transport.CredentialDescribeFromUnixNano(info.Name, info.CurrentVersion, deletedAt, info.Destroyed, info.Metadata), nil
}

// Request dispatch handlers of the lifecycle verbs.

func handleCredentialSoftDelete(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.CredentialSoftDeleteRequest)
	if !ok {
		return &InvalidRequestError{Method: "CredentialSoftDelete"}
	}
	return t.CredentialSoftDelete(ctx, r)
}

func handleCredentialUndelete(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.CredentialUndeleteRequest)
	if !ok {
		return &InvalidRequestError{Method: "CredentialUndelete"}
	}
	return t.CredentialUndelete(ctx, r)
}

func handleCredentialDestroyVersions(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.CredentialDestroyVersionsRequest)
	if !ok {
		return &InvalidRequestError{Method: "CredentialDestroyVersions"}
	}
	return t.CredentialDestroyVersions(ctx, r)
}

func handleCredentialSetMetadata(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.CredentialSetMetadataRequest)
	if !ok {
		return &InvalidRequestError{Method: "CredentialSetMetadata"}
	}
	return t.CredentialSetMetadata(ctx, r)
}

func handleCredentialDescribe(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*transport.CredentialDescribeRequest)
	if !ok {
		return &InvalidRequestError{Method: "CredentialDescribe"}
	}
	result, err := t.CredentialDescribe(ctx, r)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.CredentialDescribeResponse); ok {
		*out = result
	}
	return nil
}
