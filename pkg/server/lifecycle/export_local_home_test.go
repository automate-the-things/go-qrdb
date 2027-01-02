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

package lifecycle

// LocalTenantHomesOf returns n's standalone home opener, nil until
// AttachLocalTenantHomes has run, to the package's external tests
// (lifecycle_test). Node is part of the sdk/go public surface
// (server.LifecycleNode) and no public accessor was granted for the opener
// (ruling 2021), so this exists only in the test binary.
func LocalTenantHomesOf(n *Node) *LocalTenantHomes { return n.localHomes }
