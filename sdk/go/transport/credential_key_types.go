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

package transport

import "time"

// CredentialKeyWrapping names one member's wrapping of a credential store's
// data key. It carries no key material.
type CredentialKeyWrapping struct {
	// ReplicaID is the member that made the wrapping and opens it.
	ReplicaID uint64 `json:"replica_id" yaml:"replica_id"`
	// TenantID is the tenant whose store the key seals; empty for the system
	// store.
	TenantID string `json:"tenant_id,omitempty" yaml:"tenant_id,omitempty"`
	// Wrapper is the name of the key wrapper that made the wrapping.
	Wrapper string `json:"wrapper" yaml:"wrapper"`
	// CreatedAt is when the wrapping was made.
	CreatedAt time.Time `json:"created_at" yaml:"created_at"`
}

// CredentialKeyStatusResponse lists every member's wrapping of every
// credential store's data key.
type CredentialKeyStatusResponse struct {
	Wrappings []CredentialKeyWrapping `json:"wrappings" yaml:"wrappings"`
}
