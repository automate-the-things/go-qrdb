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

	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// RoleLookup resolves a role by ID. role.RoleServicer satisfies it.
type RoleLookup interface {
	GetRole(ctx context.Context, id string) (*role.Role, error)
}

// MappingServicer defines the operations on identity provider mappings.
// GetMapping and DeleteMapping act in the tenant of the context. There is no
// update: a change is a delete and a create.
type MappingServicer interface {
	// CreateMapping stores a mapping. The role must be a live role of the
	// tenant (*RoleNotInTenantError otherwise), the same mapping must not be
	// stored already (*MappingExistsError) and the provider must have room
	// for it (*MappingLimitError). A prefix mapping to Security Officer,
	// Admin, tenant agent or Owner is refused with *ValidationError.
	CreateMapping(ctx context.Context, req *CreateMappingRequest) (*Mapping, error)

	// GetMapping returns the mapping with the given ID
	// (*MappingNotFoundError when absent or of another tenant).
	GetMapping(ctx context.Context, id string) (*Mapping, error)

	// DeleteMapping removes the mapping with the given ID
	// (*MappingNotFoundError when absent or of another tenant).
	DeleteMapping(ctx context.Context, id string) error

	// ListMappings returns a page of the tenant's mappings, or of one
	// provider's, ordered by ID.
	ListMappings(ctx context.Context, req *ListMappingsRequest) (*ListMappingsResponse, error)
}
