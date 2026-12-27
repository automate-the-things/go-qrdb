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

import "github.com/jeremyhahn/go-qrdb/pkg/permission"

// The named-credential permissions are self-scope: every tenant has its own
// named-credential store, and an identity exercises these in its own tenant,
// against that tenant's store only. The system tenant's store is the node-wide
// one.
const (
	// PermissionCredentialsSubmit ("credentials:submit") submits a named
	// credential.
	PermissionCredentialsSubmit = permission.CredentialsSubmit

	// PermissionCredentialsStrategy ("credentials:strategy") reads the
	// strategy of the caller's credential store.
	PermissionCredentialsStrategy = permission.CredentialsStrategy

	// PermissionCredentialsList ("credentials:list") lists named credentials.
	PermissionCredentialsList = permission.CredentialsList

	// PermissionCredentialsDelete ("credentials:delete") deletes a named
	// credential.
	PermissionCredentialsDelete = permission.CredentialsDelete

	// PermissionCredentialsRotate ("credentials:rotate") rotates a named
	// credential to a new version.
	PermissionCredentialsRotate = permission.CredentialsRotate

	// PermissionCredentialsGCExpired ("credentials:gc_expired") removes
	// expired credential versions.
	PermissionCredentialsGCExpired = permission.CredentialsGCExpired

	// PermissionCredentialsRetrieveVersion ("credentials:retrieve_version")
	// retrieves one version of a named credential.
	PermissionCredentialsRetrieveVersion = permission.CredentialsRetrieveVersion

	// PermissionCredentialsListVersions ("credentials:list_versions") lists a
	// named credential's versions.
	PermissionCredentialsListVersions = permission.CredentialsListVersions

	// PermissionCredentialsStore ("credentials:store") stores a named
	// credential.
	PermissionCredentialsStore = permission.CredentialsStore

	// PermissionCredentialsRetrieve ("credentials:retrieve") retrieves a named
	// credential's current version.
	PermissionCredentialsRetrieve = permission.CredentialsRetrieve
)

// The credential data-key permissions are cross-scope: they act on the key of
// every credential store of a node, so only an identity of the system tenant
// may use them, whatever its role grants.
const (
	// PermissionCredentialsRewrapKey ("credentials:rewrap_key") wraps the
	// credential data key again for the node that serves the call.
	PermissionCredentialsRewrapKey = permission.CredentialsRewrapKey

	// PermissionCredentialsKeyStatus ("credentials:key_status") reads the
	// wrapper name and time of every wrapping of the credential data key.
	PermissionCredentialsKeyStatus = permission.CredentialsKeyStatus
)
