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

package middleware

// AwaitingAdminCredentialError is returned by every transport's
// awaiting-admin-credential gate (go-qrdb#548 review item 3) when a node is
// in that boot state -- auth.mtls_binding_policy is "required" and the
// bootstrap admin holds no live certificate binding -- and the request
// names a verb outside the two the node still serves there: ceremony
// status, and ceremony-initialize (which CeremonyServiceWithAdminRebind
// treats as the admin-credential retry once the ceremony is already
// initialized).
//
// The node is not locked up: re-run `qrdb init` against the Raft leader
// with --admin-csr, --admin-cert or --admin-generate to bind a certificate,
// after which the gate opens and the node serves normally -- no restart
// required. ClassifyAuthError maps this to AuthFailureUnavailable: neither
// the caller's credential nor a grant failed, so retry (once an admin
// certificate binds) is the honest instruction, the same shape as every
// other AuthFailureUnavailable member.
type AwaitingAdminCredentialError struct{}

// Error implements error.
func (e *AwaitingAdminCredentialError) Error() string {
	return `auth: node is awaiting admin credential (auth.mtls_binding_policy is "required" and the bootstrap admin holds no live certificate binding); ` +
		`re-run "qrdb init" against the Raft leader with --admin-csr, --admin-cert or --admin-generate to bind one`
}
