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

// credentialKeys admits and authorizes method, then returns the data-key
// surface of the injected CredentialServicer.
func (t *Transport) credentialKeys(ctx context.Context, method string) (context.Context, service.CredentialKeyServicer, error) {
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
	ks, err := service.CredentialKeys(t.credentialSvc)
	if err != nil {
		return ctx, nil, err
	}
	return ctx, ks, nil
}

// RewrapCredentialKey wraps the credential data key again for this node.
func (t *Transport) RewrapCredentialKey(ctx context.Context) error {
	ctx, ks, err := t.credentialKeys(ctx, "RewrapCredentialKey")
	if err != nil {
		return err
	}
	return ks.RewrapCredentialKey(ctx)
}

// CredentialKeyStatus returns the wrapper name and time of every wrapping.
func (t *Transport) CredentialKeyStatus(ctx context.Context) (*transport.CredentialKeyStatusResponse, error) {
	ctx, ks, err := t.credentialKeys(ctx, "CredentialKeyStatus")
	if err != nil {
		return nil, err
	}
	wrappings, err := ks.CredentialKeyStatus(ctx)
	if err != nil {
		return nil, err
	}
	out := &transport.CredentialKeyStatusResponse{Wrappings: make([]transport.CredentialKeyWrapping, 0, len(wrappings))}
	for _, w := range wrappings {
		out.Wrappings = append(out.Wrappings, transport.CredentialKeyWrapping{
			ReplicaID: w.ReplicaID,
			TenantID:  w.TenantID,
			Wrapper:   w.Wrapper,
			CreatedAt: w.CreatedAt.UTC(),
		})
	}
	return out, nil
}

// Request dispatch handlers of the data-key verbs.

func handleRewrapCredentialKey(ctx context.Context, t *Transport, _, _ any) error {
	return t.RewrapCredentialKey(ctx)
}

func handleCredentialKeyStatus(ctx context.Context, t *Transport, _, resp any) error {
	result, err := t.CredentialKeyStatus(ctx)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.CredentialKeyStatusResponse); ok {
		*out = result
	}
	return nil
}
