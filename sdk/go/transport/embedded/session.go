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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// sessionClient is the embedded implementation of
// transport.SessionClient. It is a thin façade over the configured
// SessionIssuer — Login owns issuance, Session owns validation and
// invalidation.
type sessionClient struct {
	transport *Transport
}

// Compile-time interface assertion.
var _ transport.SessionClient = (*sessionClient)(nil)

// ResolveIdentity returns the Identity bound to the given bearer.
func (c *sessionClient) ResolveIdentity(ctx context.Context, bearer string) (*transport.Identity, error) {
	ctx, err := c.transport.admit(ctx, "SessionClient.ResolveIdentity")
	if err != nil {
		return nil, err
	}
	if c.transport.sessionIssuer == nil {
		return nil, &MissingSessionIssuerError{}
	}
	if bearer == "" {
		return nil, &transport.InvalidBearerError{Reason: "empty bearer"}
	}
	id, err := c.transport.sessionIssuer.Resolve(ctx, bearer)
	if err != nil {
		return nil, err
	}
	return identityToTransport(id), nil
}

// Revoke invalidates the bearer.
func (c *sessionClient) Revoke(ctx context.Context, bearer string) error {
	ctx, err := c.transport.admit(ctx, "SessionClient.Revoke")
	if err != nil {
		return err
	}
	if c.transport.sessionIssuer == nil {
		return &MissingSessionIssuerError{}
	}
	if bearer == "" {
		return &transport.InvalidBearerError{Reason: "empty bearer"}
	}
	return c.transport.sessionIssuer.Revoke(ctx, bearer)
}

// SessionClient returns the embedded session client projection.
func (t *Transport) SessionClient() transport.SessionClient {
	return &sessionClient{transport: t}
}
