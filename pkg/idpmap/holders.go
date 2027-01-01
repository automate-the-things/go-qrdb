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

package idpmap

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// NewRoleRevoker returns the role.HolderRevoker that deletes the mappings of
// a deleted role from kv. A role store over the same kv composes it with the
// other revokers through role.HolderRevokers.
func NewRoleRevoker(kv kvstore.KVStore, opts ...Option) (role.HolderRevoker, error) {
	s, err := newMappingStore(kv, opts...)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// NewRoutingRoleRevoker is NewRoleRevoker for a tenant-routed deployment:
// each call deletes the mappings from the tenant's own store.
func NewRoutingRoleRevoker(resolver tenant.StoreResolver, opts ...Option) (role.HolderRevoker, error) {
	r, err := newRoutingService(resolver, opts...)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// RevokeRole implements role.HolderRevoker: it deletes every mapping of
// tenantID that names roleID and reports how many it deleted. One sweep is
// enough: DeleteRole marks the role Deleting first, and a create that writes
// its mapping after the mark reads the role again and removes the mapping
// itself. A retry deletes what an earlier attempt did not reach.
func (s *kvMappingStore) RevokeRole(ctx context.Context, tenantID, roleID string) (int, error) {
	mappings, err := s.scan(ctx, "revoke_role", keyPrefixPrimary, tenantid.Normalize(tenantID))
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, m := range mappings {
		if m.RoleID != roleID {
			continue
		}
		done, err := s.remove(ctx, "revoke_role", m)
		if err != nil {
			return deleted, err
		}
		if done {
			deleted++
			s.emitAudit(ctx, "delete", m, map[string]any{"reason": "role_deleted"})
		}
	}
	return deleted, nil
}

// RevokeRole implements role.HolderRevoker over the tenant's own store.
func (r *routingMappingService) RevokeRole(ctx context.Context, tenantID, roleID string) (int, error) {
	svc, err := r.storeFor(ctx, tenantid.Normalize(tenantID))
	if err != nil {
		return 0, &StoreError{Op: "revoke_role", Detail: "resolve tenant store", Err: err}
	}
	return svc.RevokeRole(ctx, tenantID, roleID)
}
