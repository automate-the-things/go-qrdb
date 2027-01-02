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
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// credentialSource is a credential service's live backend.
// *credentials.CredentialService satisfies it.
type credentialSource interface {
	Backend() credentials.BackendDescriptor
}

// credentialStore reports tenantID's credential store. Every tenant's
// credential service keeps its values through the backend of the node's
// service it is derived from, so that service answers for all of them, also
// while a tenant's barrier is sealed and its own service cannot be built.
//
// It is nil when Credentials is unset, and for a tenant that has no
// credential store: credentials.TenantStore refuses a tenant without a barrier
// of its own, except the system tenant, whose store is the node's.
func (r *Reporter) credentialStore(tenantID string, isolation tenant.IsolationType) *CredentialProtection {
	if r.Credentials == nil {
		return nil
	}
	if !tenantid.IsSystem(tenantID) && !tenant.IAMBehindTenantBarrier(isolation) {
		return nil
	}
	backend := r.Credentials.Backend()
	return &CredentialProtection{Backend: backend.Name, Provider: backend.Provider, Custody: backend.Custody}
}
