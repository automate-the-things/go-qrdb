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

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// storeFor resolves the caller's store for a verb on name. A system-store
// name under a prefix the hosting program reserves is refused with
// *credentials.ReservedCredentialNameError before the store is resolved, so
// the answer never depends on whether the credential exists. Every verb that
// takes a name goes through it. A tenant's store reserves only the names of
// service principals' secrets, which no store serves through these verbs.
func (s *CredentialService) storeFor(ctx context.Context, name string) (*credentials.CredentialService, error) {
	if tenantid.IsSystem(tenant.FromContext(ctx)) {
		if err := s.creds.CheckNameReserved(name); err != nil {
			return nil, err
		}
	}
	c, err := s.store(ctx)
	if err != nil {
		return nil, err
	}
	if err := c.CheckNameReserved(name); err != nil {
		return nil, err
	}
	return c, nil
}
