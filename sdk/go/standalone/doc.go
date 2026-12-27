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

// Package standalone composes a flat single-node QRDB server in process:
// NewServer opens the configured storage backend and engine, the optional
// seal barrier and audit trail, and the lease-expiry sweeper, and returns a
// Server whose Client talks to them through the embedded transport.
//
// It is a package of its own, rather than part of sdk/go/transport/embedded,
// so that an application which composes its node some other way (sdk/go/node)
// and only needs the transport does not compile this composer's storage
// engines and node lifecycle.
package standalone
