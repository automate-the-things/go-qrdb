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

package sdk

import (
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// IAM groups (go-qrdb#1651). A group is a named set of roles of one tenant;
// every member holds the group's roles. Client.Groups returns the client.

// GroupClient is the IAM group management surface.
type GroupClient = transport.GroupClient

// Group is an IAM group record as the transports return it.
type Group = transport.Group

// CreateGroupRequest creates a group.
type CreateGroupRequest = transport.CreateGroupRequest

// GetGroupByNameRequest looks a group up by its tenant-scoped name.
type GetGroupByNameRequest = transport.GetGroupByNameRequest

// UpdateGroupRequest changes a group's name, description or role set.
type UpdateGroupRequest = transport.UpdateGroupRequest

// ListGroupsRequest pages through a tenant's groups.
type ListGroupsRequest = transport.ListGroupsRequest

// ListGroupsResponse is one page of groups.
type ListGroupsResponse = transport.ListGroupsResponse

// GroupMember is one member of a group.
type GroupMember = transport.GroupMember

// ListGroupMembersResponse lists the members of a group.
type ListGroupMembersResponse = transport.ListGroupMembersResponse

// GroupNotFoundError is returned when a group does not exist in the
// caller's view (absent, or of another tenant).
type GroupNotFoundError = group.GroupNotFoundError

// GroupNameTakenError is returned when a tenant already has a group of
// that name.
type GroupNameTakenError = group.GroupNameTakenError

// GroupRoleNotInTenantError is returned when a group would carry a role
// that is not a role of the group's tenant.
type GroupRoleNotInTenantError = group.RoleNotInTenantError

// GroupValidationError is returned for a malformed group request.
type GroupValidationError = group.ValidationError
