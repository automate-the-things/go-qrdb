// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secret"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TenantScopedCredentialRetrieve returns the node's tenant-scoped
// secret.CredentialRetrieveFunc: secret.NewTenantScopedCredentialRetrieve
// built from the node's own barrier registry, attached tenant home source
// (tenant.LocalHomes on a standalone node, the Raft-backed homes on a
// clustered one) and core credential service. tenantIDFromCtx reads the
// request's tenant ID; a request whose context carries one reads only that
// tenant's own store, and one that carries none reads the system store.
//
// It returns an error wrapping secret.ErrTenantScopedRetrieveUnavailable,
// naming the missing part, when the node has no barrier registry (seal
// disabled or still sealed), no tenant home source or no core credential
// service.
//
// The returned function resolves those parts from the node on every call,
// so it keeps serving after the node rebuilds its data plane (an unseal or
// an encryption migration); a call made while one is missing fails with the
// same error and never falls back to the system store.
func (n *Node) TenantScopedCredentialRetrieve(tenantIDFromCtx func(context.Context) (string, bool)) (secret.CredentialRetrieveFunc, error) {
	if _, _, _, err := n.tenantScopedRetrieveParts(); err != nil {
		return nil, err
	}
	return func(ctx context.Context, name string) (*secure.Buffer, error) {
		registry, homes, system, err := n.tenantScopedRetrieveParts()
		if err != nil {
			return nil, err
		}
		return secret.NewTenantScopedCredentialRetrieve(registry, homes, system, tenantIDFromCtx)(ctx, name)
	}, nil
}

// tenantScopedRetrieveParts reads the barrier registry, tenant home source
// and core credential service TenantScopedCredentialRetrieve builds from.
func (n *Node) tenantScopedRetrieveParts() (*seal.BarrierRegistry, tenant.HomeStoreSource, *credentials.CredentialService, error) {
	registry := n.BarrierRegistry()
	if registry == nil {
		return nil, nil, nil, fmt.Errorf("%w: no barrier registry (seal disabled or sealed)", secret.ErrTenantScopedRetrieveUnavailable)
	}
	svcs := n.Services()
	if svcs == nil {
		return nil, nil, nil, fmt.Errorf("%w: node services not built", secret.ErrTenantScopedRetrieveUnavailable)
	}
	homes := svcs.TenantHomes()
	if homes == nil {
		return nil, nil, nil, fmt.Errorf("%w: no tenant home source attached", secret.ErrTenantScopedRetrieveUnavailable)
	}
	system := svcs.CredentialCore()
	if system == nil {
		return nil, nil, nil, fmt.Errorf("%w: no core credential service", secret.ErrTenantScopedRetrieveUnavailable)
	}
	return registry, homes, system, nil
}
