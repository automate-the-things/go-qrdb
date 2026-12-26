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

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// credentialCall checks the transport is open and req is set before a
// credential lifecycle RPC.
func (t *Transport) credentialCall(method string, reqNil bool) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if reqNil {
		return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	return nil
}

// CredentialSoftDelete marks a credential deleted and keeps its versions.
func (t *Transport) CredentialSoftDelete(ctx context.Context, req *transport.CredentialSoftDeleteRequest) error {
	if err := t.credentialCall("CredentialSoftDelete", req == nil); err != nil {
		return err
	}
	if _, err := t.client.CredentialSoftDelete(ctx, &pb.CredentialSoftDeleteRequest{Name: req.Name}); err != nil {
		return mapGRPCError("CredentialSoftDelete", err)
	}
	return nil
}

// CredentialUndelete makes a soft-deleted credential live again.
func (t *Transport) CredentialUndelete(ctx context.Context, req *transport.CredentialUndeleteRequest) error {
	if err := t.credentialCall("CredentialUndelete", req == nil); err != nil {
		return err
	}
	if _, err := t.client.CredentialUndelete(ctx, &pb.CredentialUndeleteRequest{Name: req.Name}); err != nil {
		return mapGRPCError("CredentialUndelete", err)
	}
	return nil
}

// CredentialDestroyVersions wipes the named versions, or every retained
// version when none is named.
func (t *Transport) CredentialDestroyVersions(ctx context.Context, req *transport.CredentialDestroyVersionsRequest) error {
	if err := t.credentialCall("CredentialDestroyVersions", req == nil); err != nil {
		return err
	}
	_, err := t.client.CredentialDestroyVersions(ctx, &pb.CredentialDestroyVersionsRequest{
		Name:     req.Name,
		Versions: req.Versions,
	})
	if err != nil {
		return mapGRPCError("CredentialDestroyVersions", err)
	}
	return nil
}

// CredentialSetMetadata replaces a credential's metadata.
func (t *Transport) CredentialSetMetadata(ctx context.Context, req *transport.CredentialSetMetadataRequest) error {
	if err := t.credentialCall("CredentialSetMetadata", req == nil); err != nil {
		return err
	}
	_, err := t.client.CredentialSetMetadata(ctx, &pb.CredentialSetMetadataRequest{
		Name:     req.Name,
		Metadata: req.Metadata,
	})
	if err != nil {
		return mapGRPCError("CredentialSetMetadata", err)
	}
	return nil
}

// CredentialDescribe returns a credential's state without its value.
func (t *Transport) CredentialDescribe(ctx context.Context, req *transport.CredentialDescribeRequest) (*transport.CredentialDescribeResponse, error) {
	if err := t.credentialCall("CredentialDescribe", req == nil); err != nil {
		return nil, err
	}
	resp, err := t.client.CredentialDescribe(ctx, &pb.CredentialDescribeRequest{Name: req.Name})
	if err != nil {
		return nil, mapGRPCError("CredentialDescribe", err)
	}
	return transport.CredentialDescribeFromUnixNano(resp.GetName(), resp.GetCurrentVersion(),
		resp.GetDeletedAtUnixNano(), resp.GetDestroyed(), resp.GetMetadata()), nil
}
