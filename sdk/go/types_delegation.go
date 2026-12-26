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

import "github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"

// ---------------------------------------------------------------------------
// Tenant-issued delegation types
//
// A delegation is a short-lived client certificate a tenant's own login CA
// issues to an embedder's service principal, carrying a critical extension
// that names the principal and the permissions it may exercise inside the
// tenant. These aliases let an embedder read and check that extension using
// the sdk/go module alone, without reaching into go-qrdb/pkg/auth/delegation.
// ---------------------------------------------------------------------------

// DelegationGrant is the content of a delegation: Principal may act inside
// Tenant with at most the permissions in Scope. (Aliases
// pkg/auth/delegation.Grant.)
type DelegationGrant = delegation.Grant

// DelegationGrantError reports the first malformed field of a
// DelegationGrant. (Aliases pkg/auth/delegation.GrantError.)
type DelegationGrantError = delegation.GrantError

// DelegationExtensionError reports a delegation extension that is not
// critical or whose value does not parse. (Aliases
// pkg/auth/delegation.ExtensionError.)
type DelegationExtensionError = delegation.ExtensionError

// DelegationLifetimeError reports a delegation certificate whose validity
// window exceeds DelegationMaxLifetime. (Aliases
// pkg/auth/delegation.LifetimeError.)
type DelegationLifetimeError = delegation.LifetimeError

// DelegationOID identifies the delegation extension (tp-delegation,
// 1.3.6.1.4.1.29377.101.24). (Aliases pkg/auth/delegation.OID.)
var DelegationOID = delegation.OID

// DelegationDefaultLifetime is a delegation's validity when its issuer asks
// for none. (Aliases pkg/auth/delegation.DefaultLifetime.)
const DelegationDefaultLifetime = delegation.DefaultLifetime

// DelegationMaxLifetime bounds a delegation's validity at issuance and at
// verification. (Aliases pkg/auth/delegation.MaxLifetime.)
const DelegationMaxLifetime = delegation.MaxLifetime

// DelegationMaxScope bounds the number of permissions one delegation may
// name. (Aliases pkg/auth/delegation.MaxScope.)
const DelegationMaxScope = delegation.MaxScope

// DelegationPolicy is a tenant's standing delegation policy (#1186): while
// it stands, the node mints delegation certificates of Tenant to Principal,
// on the principal's own request, within Scope and TTL. The tenant writes it
// with certs:delegate and revokes it by deleting it. (Aliases
// pkg/auth/delegation.Policy.)
type DelegationPolicy = delegation.Policy

// DelegationPolicyError reports a DelegationPolicy that is malformed, or a
// mint request that exceeds one. (Aliases pkg/auth/delegation.PolicyError.)
type DelegationPolicyError = delegation.PolicyError

// ---------------------------------------------------------------------------
// Tenant-issued delegation functions
// ---------------------------------------------------------------------------

// DelegationFromCertificate returns the grant a certificate carries. found
// reports whether the delegation extension is present at all; a present
// extension that is not critical or does not parse returns
// *DelegationExtensionError. (Aliases pkg/auth/delegation.FromCertificate.)
var DelegationFromCertificate = delegation.FromCertificate

// DelegationCheckLifetime refuses a delegation certificate whose validity
// window exceeds DelegationMaxLifetime with *DelegationLifetimeError.
// (Aliases pkg/auth/delegation.CheckLifetime.)
var DelegationCheckLifetime = delegation.CheckLifetime
