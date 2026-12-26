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

// errors_canonical.go declares typed errors used by the canonical CLI
// surface (init / barrier / ceremony / ca / bootstrap / credential /
// auth) documented in each feature's docs/<feature>/cli.md.
package main

// PendingBootstrapBackendError is emitted by "bootstrap" subcommand
// handlers in qrdb. The TOFU implementation lives in xkms; qrdb
// exposes the command shape only so the canonical surface is
// identical across binaries.
type PendingBootstrapBackendError struct {
	Mode string
}

// Error returns a human-readable description.
func (e *PendingBootstrapBackendError) Error() string {
	return "bootstrap " + e.Mode + " is owned by xkms; invoke via xkmsctl bootstrap " + e.Mode + " or platformctl bootstrap " + e.Mode
}
