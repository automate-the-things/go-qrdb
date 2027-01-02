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

package protection

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// sealedCredentialStore stands in place of a backend's name while the tenant's
// barrier is sealed on this node.
const sealedCredentialStore = "sealed"

// credentialStore reports tenantID's credential store from the tenant's own
// credential service, never from the node's. While the tenant's barrier is
// sealed on this node, or not yet registered with it, there is no such
// service: the part says so and names no backend, provider or custody.
//
// It is nil when Credentials is unset, and for a tenant that has no
// credential store: credentials.TenantStore refuses a tenant without a barrier
// of its own, except the system tenant, whose store is the node's.
func (r *Reporter) credentialStore(ctx context.Context, tenantID string, isolation tenant.IsolationType) (*CredentialProtection, error) {
	if r.Credentials == nil {
		return nil, nil
	}
	if !tenantid.IsSystem(tenantID) && !tenant.IAMBehindTenantBarrier(isolation) {
		return nil, nil
	}
	store, err := r.Credentials(ctx, tenantID)
	switch {
	case errors.Is(err, credentials.ErrTenantBarrierSealed), errors.Is(err, credentials.ErrNoTenantBarrier):
		return &CredentialProtection{Backend: sealedCredentialStore}, nil
	case err != nil:
		return nil, err
	case store == nil:
		return nil, credentials.ErrNilStore
	}
	backend := store.Backend()
	return &CredentialProtection{Backend: backend.Name, Provider: backend.Provider, Custody: backend.Custody}, nil
}
