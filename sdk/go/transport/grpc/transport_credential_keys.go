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

package grpc

import (
	"context"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// RewrapCredentialKey wraps the credential data key again for the member that
// serves the call.
func (t *Transport) RewrapCredentialKey(ctx context.Context) error {
	if err := t.credentialCall("RewrapCredentialKey", false); err != nil {
		return err
	}
	if _, err := t.client.RewrapCredentialKey(ctx, &pb.RewrapCredentialKeyRequest{}); err != nil {
		return mapGRPCError("RewrapCredentialKey", err)
	}
	return nil
}

// CredentialKeyStatus returns the wrapper name and time of every wrapping.
func (t *Transport) CredentialKeyStatus(ctx context.Context) (*transport.CredentialKeyStatusResponse, error) {
	if err := t.credentialCall("CredentialKeyStatus", false); err != nil {
		return nil, err
	}
	resp, err := t.client.CredentialKeyStatus(ctx, &pb.CredentialKeyStatusRequest{})
	if err != nil {
		return nil, mapGRPCError("CredentialKeyStatus", err)
	}
	return credentialKeyStatus(resp), nil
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
