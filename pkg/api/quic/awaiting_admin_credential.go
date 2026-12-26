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

package quic

import "github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"

// awaitingAdminCredentialProbe is the abstraction the server needs to know
// whether the node is currently "awaiting admin credential" (go-qrdb#548
// review item 3). Defined as an interface, exactly like sealedWindowProbe,
// so tests can substitute a deterministic fake.
type awaitingAdminCredentialProbe interface {
	AwaitingAdminCredential() bool
}

// AwaitingAdminCredentialAllowlist is the set of native QUIC method names
// that remain reachable while the node is awaiting admin credential.
// Derived from the canonical transport-neutral verb table so it cannot
// drift from the other transports.
var AwaitingAdminCredentialAllowlist = sealedwindow.QUICAwaitingAdminCredential()

// awaitingAdminCredentialAllowed reports whether method remains reachable
// while the node is awaiting admin credential.
func awaitingAdminCredentialAllowed(method string) bool {
	_, ok := AwaitingAdminCredentialAllowlist[method]
	return ok
}
