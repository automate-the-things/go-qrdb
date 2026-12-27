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

package permission

// credentialKeyPermissions replace a node's wrapping of the credential data
// keys and read which wrapper made each member's.
//
// Both act on the node's own wrapper and on every tenant's credential store
// at once, and no route names a tenant, so ScopeSelf would compare the
// caller's tenant with itself. They are ScopeCross: only an identity of the
// system tenant exercises them. No built-in role below Owner carries them.
func credentialKeyPermissions() []Permission {
	return []Permission{
		CredentialsKeyStatus,
		CredentialsRewrapKey,
	}
}

func init() {
	RegisterScope(ScopeCross, credentialKeyPermissions()...)
}
