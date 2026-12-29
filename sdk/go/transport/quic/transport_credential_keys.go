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
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// RewrapCredentialKey wraps the credential data key again for the member that
// serves the call.
func (t *Transport) RewrapCredentialKey(ctx context.Context) error {
	_, err := t.credentialLifecycleCall(ctx, "RewrapCredentialKey", "credential.RewrapKey", false, func() proto.Message {
		return &pb.RewrapCredentialKeyRequest{}
	})
	return err
}

// CredentialKeyStatus returns the wrapper name and time of every wrapping.
func (t *Transport) CredentialKeyStatus(ctx context.Context) (*transport.CredentialKeyStatusResponse, error) {
	respBytes, err := t.credentialLifecycleCall(ctx, "CredentialKeyStatus", "credential.KeyStatus", false, func() proto.Message {
		return &pb.CredentialKeyStatusRequest{}
	})
	if err != nil {
		return nil, err
	}
	var resp pb.CredentialKeyStatusResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &unmarshalError{Err: err}
	}
	return credentialKeyStatus(&resp), nil
}

// credentialKeyStatus decodes the wire form of a key status.
func credentialKeyStatus(resp *pb.CredentialKeyStatusResponse) *transport.CredentialKeyStatusResponse {
	out := &transport.CredentialKeyStatusResponse{Wrappings: make([]transport.CredentialKeyWrapping, 0, len(resp.GetWrappings()))}
	for _, w := range resp.GetWrappings() {
		out.Wrappings = append(out.Wrappings, transport.CredentialKeyWrapping{
			ReplicaID: w.GetReplicaId(),
			TenantID:  w.GetTenantId(),
			Wrapper:   w.GetWrapper(),
			CreatedAt: time.Unix(0, w.GetCreatedAtUnixNano()).UTC(),
		})
	}
	return out
}
