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

// Package idpmap stores identity provider mappings: records that say which
// role of a tenant a claim of an identity provider gives. A mapping names its
// provider by an opaque key the layer above chooses; go-qrdb stores no
// provider record. Mappings are read at login and refresh only.
package idpmap

import "time"

const (
	// MaxMappingsPerProvider is the number of mappings one provider of a
	// tenant can have. It bounds the scan a login makes.
	MaxMappingsPerProvider = 1000

	// maxNameLength bounds a provider key and a claim name, in bytes.
	maxNameLength = 256

	// maxValueLength bounds a claim value, in bytes. It is larger than a
	// name because a directory group is often its full distinguished name.
	maxValueLength = 1024

	// defaultPageSize is the page size of a list that names none.
	defaultPageSize = 100
)

// Mapping gives the role RoleID to a login whose claim Claim, from Provider,
// has Value among its values (or, with Prefix, a value that starts with
// Value). A mapping is never changed after it is written: every field is part
// of what it means, so a change is a delete and a create.
type Mapping struct {
	// ID is the UUID the store assigned.
	ID string `json:"id"`

	// TenantID is the tenant that owns the mapping and the role.
	TenantID string `json:"tenantID"`

	// Provider is an opaque key chosen by the layer above.
	Provider string `json:"provider"`

	// Claim is the name of the claim whose values are compared.
	Claim string `json:"claim"`

	// Value is the claim value to match, compared byte for byte.
	Value string `json:"value"`

	// Prefix matches every claim value that starts with Value instead of the
	// one that equals it.
	Prefix bool `json:"prefix"`

	// RoleID is a role of TenantID.
	RoleID string `json:"roleID"`

	// RoleCreatedAt is the CreatedAt of the role record the store validated
	// when it wrote the mapping: the role's generation. A role ID that was
	// deleted and created again has another one, and a mapping of the earlier
	// role gives no role.
	RoleCreatedAt time.Time `json:"roleCreatedAt"`

	// CreatedAt records when the mapping was created (UTC).
	CreatedAt time.Time `json:"createdAt"`

	// UpdatedAt records the last modification time (UTC).
	UpdatedAt time.Time `json:"updatedAt"`
}

// CreateMappingRequest holds the fields of a new mapping.
type CreateMappingRequest struct {
	// TenantID scopes the mapping. Empty is the caller's tenant.
	TenantID string `json:"tenantID"`

	// Provider is the provider key (required).
	Provider string `json:"provider"`

	// Claim is the claim name (required).
	Claim string `json:"claim"`

	// Value is the claim value to match (required).
	Value string `json:"value"`

	// Prefix matches values that start with Value.
	Prefix bool `json:"prefix"`

	// RoleID is the role to give; it must be a live role of the tenant.
	RoleID string `json:"roleID"`
}

// ListMappingsRequest selects a page of a tenant's mappings.
type ListMappingsRequest struct {
	// TenantID scopes the list. Empty is the caller's tenant.
	TenantID string `json:"tenantID"`

	// Provider lists one provider's mappings. Empty lists all.
	Provider string `json:"provider,omitempty"`

	// Page is the 1-based page number (default 1).
	Page int `json:"page"`

	// PageSize is the number of mappings per page (default 100).
	PageSize int `json:"pageSize"`
}

// ListMappingsResponse is one page of mappings, ordered by ID.
type ListMappingsResponse struct {
	Mappings []*Mapping `json:"mappings"`
	Total    int        `json:"total"`
	HasMore  bool       `json:"hasMore"`
}
