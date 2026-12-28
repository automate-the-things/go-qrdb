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

// Package holderprofile names the holder certificate profiles. The ceremony
// CA (pkg/ceremony) stamps one of them as the second Subject OU of every
// Security Officer and share-holder certificate it signs, after the tenant:
// OU = [<tenant>, <profile>].
//
// A holder certificate proves who holds a share; it is not a login. pkg/auth
// recognises it and never resolves it to a user account, and pkg/tenant
// reserves the names as tenant ids. It is a leaf package -- it imports
// nothing from this module -- so both can use it without importing each
// other.
package holderprofile

const (
	// SecurityOfficer marks a Security Officer certificate.
	SecurityOfficer = "security-officer"

	// Custodian marks an officer or custodian share-holder certificate.
	Custodian = "custodian"
)

// profiles is the set Is recognises.
var profiles = map[string]struct{}{
	SecurityOfficer: {},
	Custodian:       {},
}

// Is reports whether name is a holder certificate profile.
func Is(name string) bool {
	_, ok := profiles[name]
	return ok
}
