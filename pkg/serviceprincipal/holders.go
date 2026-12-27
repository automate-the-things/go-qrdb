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

package serviceprincipal

import (
	"context"
	"errors"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// revokePasses bounds the sweeps RevokeRole makes. A pass that changes
// nothing ends it; another is needed only when a binding authorized before
// the role was marked for deletion was written during the last one.
const revokePasses = 8

// RoleRevoker is the role.HolderRevoker that strips a deleted role from every
// service principal of its tenant, managed or not. It names no pkg/role type:
// that package's tests import this one through pkg/user.
type RoleRevoker struct{ store *kvStore }

// NewRoleRevoker returns the RoleRevoker over the records in kv.
func NewRoleRevoker(kv kvstore.KVStore) (*RoleRevoker, error) {
	s, err := NewStore(kv)
	return revokerOver(s, err)
}

// NewRoutingRoleRevoker is NewRoleRevoker over the store resolver names for
// the role's tenant.
func NewRoutingRoleRevoker(resolver tenant.StoreResolver) (*RoleRevoker, error) {
	s, err := NewRoutingStore(resolver)
	return revokerOver(s, err)
}

func revokerOver(s Store, err error) (*RoleRevoker, error) {
	kv, ok := s.(*kvStore)
	if err != nil || !ok {
		return nil, err
	}
	return &RoleRevoker{store: kv}, nil
}

// RevokeRole removes roleID from every service principal of tenantID and
// reports how many it changed. It is idempotent.
func (r *RoleRevoker) RevokeRole(ctx context.Context, tenantID, roleID string) (int, error) {
	const op = "revoke role"
	tenantID = tenantid.Normalize(tenantID)
	store, err := r.store.resolve(ctx, tenantID)
	if err != nil {
		return 0, &StoreError{Op: op, Detail: "resolve tenant store", Err: err}
	}
	kv, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return 0, ErrStoreNotAtomic
	}
	total := 0
	for range revokePasses {
		var holders []string
		err := kv.Scan(ctx, primaryKey(tenantID, ""), func(key string, value []byte) error {
			p, err := decode(value, tenantID, key, op)
			if err == nil && slices.Contains(p.RoleIDs, roleID) {
				holders = append(holders, p.ID)
			}
			return err
		})
		if err != nil {
			return total, &StoreError{Op: op, Detail: "scan", Err: err}
		}
		if len(holders) == 0 {
			return total, nil
		}
		for _, id := range holders {
			_, err := change(ctx, kv, tenantID, id, op, func(p *ServicePrincipal) error {
				p.RoleIDs = slices.DeleteFunc(p.RoleIDs, func(held string) bool { return held == roleID })
				return nil
			})
			var gone *NotFoundError
			switch {
			case err == nil:
				total++
			case !errors.As(err, &gone):
				return total, err
			}
		}
	}
	return total, &ConflictError{ID: roleID}
}
