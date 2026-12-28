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

package tenant

import (
	"context"
	"fmt"
)

// CredentialRevoker revokes every credential a tenant issued when the
// tenant is deleted: what the auth chain caches about the tenant (its
// admission status, its RBAC decisions) and any credential store outside
// the tenant's own keyspace. DeleteTenant calls it past the fence, before
// the keyspace is reclaimed and the identities are released, on every run
// of the teardown, so it must be idempotent.
type CredentialRevoker interface {
	RevokeTenantCredentials(ctx context.Context, tenantID string) error
}

// CredentialTeardownWiring is implemented by both tenant services; the
// server wires its revoker through it.
type CredentialTeardownWiring interface {
	SetCredentialRevoker(CredentialRevoker)
}

var (
	_ CredentialTeardownWiring = (*TenantService)(nil)
	_ CredentialTeardownWiring = (*kvTenantService)(nil)
)

// CredentialRevocationError is a revoker failure. DeleteTenant returns it
// wrapped in *TeardownError: the delete is not complete, the tenant stays
// tombstoned (refused) and a re-issued delete runs the revoker again.
type CredentialRevocationError struct {
	TenantID string
	Err      error
}

func (e *CredentialRevocationError) Error() string {
	return fmt.Sprintf("tenant: revoke credentials of %s: %v", e.TenantID, e.Err)
}

func (e *CredentialRevocationError) Unwrap() error { return e.Err }

// SetCredentialRevoker sets the revoker the teardown calls. Nil disables it.
func (t *teardownSeams) SetCredentialRevoker(r CredentialRevoker) { t.credentials = r }

// revokeCredentials runs the revoker, failing closed: an error stops the
// teardown before anything is destroyed or released.
func (t *teardownSeams) revokeCredentials(ctx context.Context, tenantID string) error {
	if t.credentials == nil {
		return nil
	}
	if err := t.credentials.RevokeTenantCredentials(ctx, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: &CredentialRevocationError{TenantID: tenantID, Err: err}}
	}
	return nil
}
