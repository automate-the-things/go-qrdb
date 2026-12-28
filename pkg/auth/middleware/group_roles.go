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

package middleware

import (
	"context"
	"errors"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// GroupResolver resolves an IAM group by ID. group.GroupServicer satisfies it.
type GroupResolver interface {
	GetGroup(ctx context.Context, id string) (*group.Group, error)
}

// WithGroupResolver sets the group store identity binding reads the roles of
// a user's IAM groups from. Without it a record's GroupIDs contribute no
// roles (fail closed).
func WithGroupResolver(g GroupResolver) Option {
	return func(m *AuthMiddleware) {
		m.groups = g
	}
}

// effectiveRoles returns the record's RoleIDs union the RoleIDs of each group
// in its GroupIDs, de-duplicated and sorted. A group that does not exist
// (*group.GroupNotFoundError), or resolves to another tenant's group,
// contributes nothing. Any other lookup error fails authentication with
// *StoreUnavailableError: dropping a group the store could not read would
// also drop the roles it carries, and with them a strict-separation
// deny-list (the SO role's), so a transient error could widen access.
func (m *AuthMiddleware) effectiveRoles(ctx context.Context, u *user.User) ([]string, error) {
	if len(u.GroupIDs) == 0 || m.groups == nil {
		return u.RoleIDs, nil
	}
	roles := slices.Clone(u.RoleIDs)
	tenantID := tenantid.Normalize(u.TenantID)
	gctx := tenant.WithTenantID(ctx, tenantID)
	for _, gid := range u.GroupIDs {
		g, err := m.groups.GetGroup(gctx, gid)
		if err != nil {
			var nf *group.GroupNotFoundError
			if errors.As(err, &nf) {
				continue
			}
			return nil, &StoreUnavailableError{Err: err}
		}
		if g == nil || g.TenantID != tenantID {
			continue
		}
		roles = append(roles, g.RoleIDs...)
	}
	slices.Sort(roles)
	return slices.Compact(roles), nil
}
