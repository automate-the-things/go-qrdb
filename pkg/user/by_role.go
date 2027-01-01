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

package user

import (
	"context"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// usersByRolePageSize is the page UsersHoldingRole reads per ListUsers call.
const usersByRolePageSize = 100

// HeldRoleIDs returns the role IDs u holds in tenantID: its own RoleIDs when
// tenantID is u's tenant, plus every role binding scoped to tenantID.
func HeldRoleIDs(u *User, tenantID string) []string {
	if u == nil {
		return nil
	}
	target := tenantid.Normalize(tenantID)
	out := make([]string, 0, len(u.RoleIDs)+len(u.RoleBindings))
	if tenantid.Normalize(u.TenantID) == target {
		out = append(out, u.RoleIDs...)
	}
	for _, b := range u.RoleBindings {
		if tenantid.Normalize(b.TenantID) == target {
			out = append(out, b.RoleID)
		}
	}
	return out
}

// UsersHoldingRole pages through tenantID's accounts and returns every one
// that holds roleID there (HeldRoleIDs). A store fault aborts the walk.
func UsersHoldingRole(ctx context.Context, svc UserServicer, tenantID, roleID string) ([]*User, error) {
	if svc == nil {
		return nil, &ValidationError{Field: "users", Reason: "must not be nil"}
	}
	if roleID == "" {
		return nil, &ValidationError{Field: "roleID", Reason: "must not be empty"}
	}
	var out []*User
	for page := 1; ; page++ {
		resp, err := svc.ListUsers(ctx, &ListUsersRequest{TenantID: tenantID, Page: page, PageSize: usersByRolePageSize})
		if err != nil {
			return nil, err
		}
		if resp == nil {
			return out, nil
		}
		for _, u := range resp.Users {
			if slices.Contains(HeldRoleIDs(u, tenantID), roleID) {
				out = append(out, u)
			}
		}
		if !resp.HasMore || len(resp.Users) == 0 {
			return out, nil
		}
	}
}
