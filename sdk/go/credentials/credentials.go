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

// Package credentials re-exports go-qrdb's per-tenant named-credential store
// resolution so SDK consumers never import the internal pkg/service path. All
// public types and constructors are aliases — there is no logic in this file.
//
// A service-layer credential servicer (sdk.NewCredentialService) serves the
// system tenant from the node-wide store it is built with. Passing
// WithTenantBarriers binds the tenant barrier lookup through which every other
// tenant's caller reaches its own store, encrypted under its own barrier; a
// servicer built without it refuses tenant callers rather than serving them
// from the node-wide store.
//
// See github.com/jeremyhahn/go-qrdb/pkg/service for the canonical
// documentation.
package credentials

import "github.com/jeremyhahn/go-qrdb/pkg/service"

// TenantBarriers looks up a tenant's barrier; *sdk.BarrierRegistry satisfies
// it.
type TenantBarriers = service.CredentialTenantBarriers

// ServiceOption configures a service-layer credential servicer.
type ServiceOption = service.CredentialServiceOption

// WithTenantBarriers binds the tenant barrier lookup the credential verbs
// resolve a tenant caller's store through.
var WithTenantBarriers = service.WithCredentialTenantBarriers
