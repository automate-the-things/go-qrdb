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

package node

import (
	"context"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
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
	if _, err := n.tenantScopedRetrieve(tenantIDFromCtx); err != nil {
		return nil, err
	}
	return func(ctx context.Context, name string) (*secure.Buffer, error) {
		retrieve, err := n.tenantScopedRetrieve(tenantIDFromCtx)
		if err != nil {
			return nil, err
		}
		return retrieve(ctx, name)
	}, nil
}

// tenantScopedRetrieve builds the retrieve from the node's current barrier
// registry and services: lifecycle.Node.TenantScopedCredentialRetrieve adds
// the attached tenant home source and the core credential service, which
// the node's services never export.
func (n *Node) tenantScopedRetrieve(tenantIDFromCtx func(context.Context) (string, bool)) (secret.CredentialRetrieveFunc, error) {
	registry := n.BarrierRegistry()
	if registry == nil {
		return nil, fmt.Errorf("%w: no barrier registry (seal disabled or sealed)", secret.ErrTenantScopedRetrieveUnavailable)
	}
	svcs := n.Services()
	if svcs == nil {
		return nil, fmt.Errorf("%w: node services not built", secret.ErrTenantScopedRetrieveUnavailable)
	}
	return svcs.TenantScopedCredentialRetrieve(registry, tenantIDFromCtx)
}
