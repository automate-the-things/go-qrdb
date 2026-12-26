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

package transport

import "context"

// ---------------------------------------------------------------------------
// SessionClient
// ---------------------------------------------------------------------------
//
// SessionClient is the minimal session-management surface added in
// Phase 3. Today it covers the two operations transport callers need
// for an authenticated request-loop:
//
//   - ResolveIdentity: given a bearer string, return the live identity
//   - Revoke         : kill a bearer ahead of its natural expiry
//
// LoginClient handles issuance (BeginLogin / FinishLogin); SessionClient
// owns the validation / invalidation half. Splitting the surface keeps
// the auth-handshake API independent of the steady-state validation API
// so transports that delegate one but not the other don't pay the tax
// of an unused method.

// SessionClient is the SDK surface for resolving and revoking bearer
// tokens issued by LoginClient.FinishLogin.
type SessionClient interface {
	// ResolveIdentity returns the Identity bound to the given bearer.
	// Returns InvalidBearerError when the bearer is unknown or expired.
	ResolveIdentity(ctx context.Context, bearer string) (*Identity, error)

	// Revoke invalidates the bearer immediately. Subsequent
	// ResolveIdentity calls for the same bearer return
	// InvalidBearerError.
	Revoke(ctx context.Context, bearer string) error
}
