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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// credentialLifecycleCall marshals msg, calls the credential lifecycle verb
// and returns the response bytes. reqNil reports a nil SDK request.
func (t *Transport) credentialLifecycleCall(ctx context.Context, method, verb string, reqNil bool, msg func() proto.Message) ([]byte, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if reqNil {
		return nil, &transport.RequestError{Method: method, Err: &nilCredentialRequestError{Method: method}}
	}
	payload, err := proto.Marshal(msg())
	if err != nil {
		return nil, &marshalError{Err: err}
	}
	return t.call(ctx, verb, payload)
}

// CredentialSoftDelete marks a credential deleted and keeps its versions.
func (t *Transport) CredentialSoftDelete(ctx context.Context, req *transport.CredentialSoftDeleteRequest) error {
	_, err := t.credentialLifecycleCall(ctx, "CredentialSoftDelete", "credential.SoftDelete", req == nil, func() proto.Message {
		return &pb.CredentialSoftDeleteRequest{Name: req.Name}
	})
	return err
}

// CredentialUndelete makes a soft-deleted credential live again.
func (t *Transport) CredentialUndelete(ctx context.Context, req *transport.CredentialUndeleteRequest) error {
	_, err := t.credentialLifecycleCall(ctx, "CredentialUndelete", "credential.Undelete", req == nil, func() proto.Message {
		return &pb.CredentialUndeleteRequest{Name: req.Name}
	})
	return err
}

// CredentialDestroyVersions wipes the named versions, or every retained
// version when none is named.
func (t *Transport) CredentialDestroyVersions(ctx context.Context, req *transport.CredentialDestroyVersionsRequest) error {
	_, err := t.credentialLifecycleCall(ctx, "CredentialDestroyVersions", "credential.DestroyVersions", req == nil, func() proto.Message {
		return &pb.CredentialDestroyVersionsRequest{Name: req.Name, Versions: req.Versions}
	})
	return err
}

// CredentialSetMetadata replaces a credential's metadata.
func (t *Transport) CredentialSetMetadata(ctx context.Context, req *transport.CredentialSetMetadataRequest) error {
	_, err := t.credentialLifecycleCall(ctx, "CredentialSetMetadata", "credential.SetMetadata", req == nil, func() proto.Message {
		return &pb.CredentialSetMetadataRequest{Name: req.Name, Metadata: req.Metadata}
	})
	return err
}

// CredentialDescribe returns a credential's state without its value.
func (t *Transport) CredentialDescribe(ctx context.Context, req *transport.CredentialDescribeRequest) (*transport.CredentialDescribeResponse, error) {
	respBytes, err := t.credentialLifecycleCall(ctx, "CredentialDescribe", "credential.Describe", req == nil, func() proto.Message {
		return &pb.CredentialDescribeRequest{Name: req.Name}
	})
	if err != nil {
		return nil, err
	}
	var resp pb.CredentialDescribeResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &unmarshalError{Err: err}
	}
	return transport.CredentialDescribeFromUnixNano(resp.GetName(), resp.GetCurrentVersion(),
		resp.GetDeletedAtUnixNano(), resp.GetDestroyed(), resp.GetMetadata()), nil
}
