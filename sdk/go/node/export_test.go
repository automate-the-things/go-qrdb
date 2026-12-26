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

package node

import "testing"

// withoutFIPSFloor makes the node's FIPS 140-3 probe report off for one
// test, so the nodes it builds leave the cluster isolation floor where the
// config puts it. A FIPS-140 build raises the floor to strict
// (applyIsolationFloor), and a strict tenant refuses TenantServiceContext
// (owner ruling 1807 item 1); a test of the ceremony context on a
// non-strict tenant therefore runs as a non-FIPS build would, under the
// FIPS 140-3 CI leg as elsewhere. The package's tests do not run in
// parallel, so the override reaches no other test.
func withoutFIPSFloor(t *testing.T) {
	t.Helper()
	prev := fipsEnabled
	fipsEnabled = func() bool { return false }
	t.Cleanup(func() { fipsEnabled = prev })
}

// WithoutFIPSFloorForTest is withoutFIPSFloor for the package's external
// tests.
func WithoutFIPSFloorForTest(t *testing.T) {
	t.Helper()
	withoutFIPSFloor(t)
}
